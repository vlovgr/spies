/*
 * Copyright 2025 Magine Pro
 * Copyright 2026 Viktor Rudebeck
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package spies.internal

import cats.effect.kernel.Async
import cats.syntax.all.*
import fs2.Chunk
import fs2.io.net.Socket
import java.util.Arrays
import scala.annotation.tailrec
import scala.concurrent.duration.*
import spies.MemcachedError
import spies.internal.Ascii.Reply
import spies.internal.Ascii.Request

/**
  * Sends the operations of a node over a connection, and completes them with
  * the replies. Replies arrive in the same order as the requests were sent.
  *
  * @param maxInFlight the maximum number of operations waiting for a reply
  * @param maxSilence how long to wait for the node to reply, or accept more
  *                   data, before the connection is considered to be lost
  */
private[spies] final class Connection[F[_]](
  node: Node,
  socket: Socket[F],
  maxInFlight: Int,
  maxSilence: FiniteDuration,
  maxValueSize: Int
)(
  implicit F: Async[F]
) {
  private val decoder = new Ascii.Decoder(maxValueSize, Connection.maxBytes)
  private val encoder = new Ascii.Encoder(Connection.maxBytes)

  // The operation to send next, if it has already been removed from the queue
  private var operation: Operation = null
  private var sent = 0L

  // Since when the writer has been sending without having to wait, or 0 if it's waiting
  private var busySince = 0L

  // Whether there are likely more replies waiting to be received
  private var isBehind = false

  @volatile private var replied = 0L
  @volatile private var receivedAt = System.nanoTime()
  @volatile private var writingSince = 0L

  /**
    * Uses the connection until it's lost, and then raises the reason.
    */
  def run: F[Unit] =
    F.guarantee(F.race(F.race(receiveAll, sendAll), watch).void, F.delay(node.release()))

  private def receiveAll: F[Unit] =
    F.defer {
      val missing = decoder.missing
      if (missing > Connection.maxBytes)
        // Receives the rest of a large value into its own array, to only copy it once
        socket.readN(math.min(missing, Connection.maxPieceBytes).toInt).flatMap { bytes =>
          if (bytes.nonEmpty) receiveAll(bytes, isFull = isBehind) else closed
        }
      else
        socket.read(Connection.maxBytes).flatMap {
          // Receiving this much means there is likely more to receive already
          case Some(bytes) => receiveAll(bytes, isFull = bytes.size >= Connection.maxBytes)
          case None => closed
        }
    }

  /**
    * Completes operations using the received bytes, and then receives more.
    *
    * Only the thread which starts to wait for more bytes will notice when they arrive.
    * The callers of completed operations could keep that thread busy, like when
    * compressing values, so this lets them continue before starting to wait.
    */
  private def receiveAll(bytes: Chunk[Byte], isFull: Boolean): F[Unit] =
    F.delay {
      val repliedBefore = replied
      receive(bytes, isFull)
      replied != repliedBefore
    }.flatMap(hasCompleted => if (hasCompleted && !isFull) F.cede >> receiveAll else receiveAll)

  private def closed: F[Unit] =
    F.raiseError(MemcachedError(s"${node.address} closed the connection"))

  private def receive(bytes: Chunk[Byte], isFull: Boolean): Unit = {
    receivedAt = System.nanoTime()
    decoder.append(bytes)
    var reply = decoder.next()
    while (reply ne Reply.Incomplete) {
      receive(reply)
      reply = decoder.next()
    }

    // Sending and receiving at the same time slows down both, so if there are more
    // replies already, new requests wait until those replies have been received
    isBehind = isFull && !node.inFlight.isEmpty
    if (isBehind) node.hold() else node.release()
  }

  private def receive(reply: Reply): Unit = {
    val operation = node.inFlight.peek()
    if (operation eq null) throw unexpectedReply

    operation.request match {
      case _: Request.Get =>
        reply match {
          case value: Reply.Value =>
            receiveValue(value.key, value)
          case Reply.TooLarge(key, size) =>
            receiveValue(
              key,
              Reply.Failure(s"the value is $size bytes, and the maximum is $maxValueSize bytes", None)
            )
          case Reply.End | _: Reply.Error =>
            receiveEnd(reply)
          case _ =>
            throw unexpectedReply
        }

      case command: Request.Command =>
        if (!command.accepts(reply)) throw unexpectedReply
        node.inFlight.poll()
        replied += 1
        operation.complete(reply)

        reply match {
          // The node might continue by treating the value as a request
          case error: Reply.Error if command.isStore && !error.isServerError =>
            throw MemcachedError(s"${node.address} did not accept a request: ${error.message}")
          case _ =>
            ()
        }
    }
  }

  /**
    * Completes the first of the operations sent together which has the specified key.
    *
    * This is almost always the first operation without a reply. Although unusual,
    * there could be proxies which don't preserve the order of keys.
    */
  private def receiveValue(key: Array[Byte], reply: Reply): Unit = {
    val operations = node.inFlight.iterator

    @tailrec
    def loop(isFirst: Boolean): Unit = {
      if (!operations.hasNext) throw unexpectedReply
      val operation = operations.next()
      val request = Connection.get(operation)

      if (!request.isReceived && Arrays.equals(request.key, key)) {
        request.isReceived = true
        if (isFirst && !request.isLast) {
          node.inFlight.poll()
          replied += 1
        }
        operation.complete(reply)
      } else if (request.isLast) throw unexpectedReply
      else loop(isFirst = false)
    }

    loop(isFirst = true)
  }

  /**
    * Completes the remaining operations of those sent together.
    */
  @tailrec
  private def receiveEnd(reply: Reply): Unit = {
    val operation = node.inFlight.poll()
    if (operation eq null) throw unexpectedReply
    val request = Connection.get(operation)
    replied += 1
    if (!request.isReceived) operation.complete(reply)
    if (!request.isLast) receiveEnd(reply)
  }

  private def unexpectedReply: MemcachedError =
    MemcachedError(s"${node.address} sent an unexpected reply")

  private def sendAll: F[Unit] =
    F.defer {
      val write = new Operation.Write
      val bytes = nextBytes(write)
      node.releaseWaiting()

      if (bytes.nonEmpty) {
        writingSince = System.nanoTime()
        if (busySince == 0L) busySince = writingSince
        socket.write(bytes) >> F.defer {
          write.finishedAt = System.nanoTime()
          writingSince = 0L
          if (write.finishedAt - busySince < Connection.maxBusy) sendAll
          else pause(write.finishedAt, Connection.maxYields) >> sendAll
        }
      } else park >> sendAll
    }

  private def canSend: Boolean =
    sent - replied < maxInFlight

  /**
    * Yields until the thread should have checked for received bytes.
    *
    * As long as a thread has something to run, it only checks for received bytes once
    * in a while. If the writer never had to wait, replies could remain unnoticed for
    * several milliseconds, including those from other nodes.
    */
  private def pause(since: Long, yields: Int): F[Unit] =
    F.cede >> F.defer {
      val now = System.nanoTime()
      if (yields > 1 && now - since < Connection.maxPause) pause(since, yields - 1)
      else F.delay { busySince = now }
    }

  private def nextBytes(write: Operation.Write): Chunk[Byte] = {
    while (nextOperation() && encoder.add(operation.request)) {
      operation.write = write
      operation = null
    }
    encoder.result()
  }

  @tailrec
  private def nextOperation(): Boolean =
    if (operation ne null) true
    else if (!canSend) false
    else {
      val next = node.poll()
      if (next eq null) false
      else if (next.send()) {
        node.inFlight.offer(next)
        operation = next
        sent += 1
        true
      } else nextOperation()
    }

  /**
    * Waits until there is something to send.
    */
  private def park: F[Unit] =
    F.async { callback =>
      F.delay {
        busySince = 0L
        node.park(callback)
        if (canSend && !node.isIdle) node.wake()
        Some(F.unit)
      }
    }

  /**
    * Raises an error if the node is not responding.
    *
    * If a node or the network disappears without the connection being
    * closed, it could otherwise take many minutes until it's noticed.
    */
  private def watch: F[Unit] =
    F.defer {
      val remaining = maxSilence - silence
      if (remaining > Duration.Zero) F.sleep(remaining) >> watch
      else F.raiseError(MemcachedError(s"${node.address} has not responded for $maxSilence"))
    }

  private def silence: FiniteDuration = {
    val now = System.nanoTime()
    val writing = writingSince
    val blocked = if (writing != 0L) now - writing else 0L

    // Requests which are still being sent, like large values, can't have a reply yet
    val oldest = node.inFlight.peek()
    val write = if (oldest ne null) oldest.write else null
    val finishedAt = if (write ne null) write.finishedAt else 0L
    val unanswered = if (finishedAt != 0L) math.min(now - finishedAt, now - receivedAt) else 0L

    math.max(blocked, unanswered).nanos
  }
}

private[spies] object Connection {

  /**
    * The maximum number of bytes to read or write at a time.
    */
  private val maxBytes: Int = 64 * 1024

  /**
    * How many nanoseconds the writer can keep a thread busy before it has to pause.
    */
  private val maxBusy: Long = 100.micros.toNanos

  /**
    * The maximum number of nanoseconds to pause. When there are
    * others using the thread, yielding could otherwise take long.
    */
  private val maxPause: Long = 50.micros.toNanos

  /**
    * The maximum number of bytes to read at a time for the rest of a large value.
    *
    * This is less than 512 KB, since garbage collectors might treat larger arrays differently.
    */
  private val maxPieceBytes: Long = 500L * 1024L

  /**
    * How many times to yield when pausing. Cats Effect threads check
    * for received bytes after running something this many times.
    */
  private val maxYields: Int = 128

  private def get(operation: Operation): Request.Get =
    operation.request match {
      case get: Request.Get => get
      case _ => throw new IllegalStateException("expected a request for a value")
    }
}
