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

import com.comcast.ip4s.Host
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable.ListBuffer

/**
  * The operations for a node, along with the state of the connection.
  */
private[spies] final class Node(val endpoint: Node.Endpoint, maxQueued: Int) {
  private val queue = new ConcurrentLinkedQueue[Operation]
  private val queued = new AtomicInteger
  private val waiting = new ConcurrentLinkedQueue[Node.Waiting]
  private val writer = new AtomicReference[Either[Throwable, Unit] => Unit]
  @volatile private var isHeld = false

  def address: SocketAddress[Host] =
    endpoint.address

  /**
    * Operations which have been at least partly sent, oldest first.
    */
  val inFlight: ConcurrentLinkedQueue[Operation] =
    new ConcurrentLinkedQueue[Operation]

  /**
    * Whether the node should be used, which includes when connecting for the first time.
    */
  @volatile var isAvailable: Boolean = true

  @volatile var isConnected: Boolean = false

  /**
    * Why the node is not connected.
    */
  @volatile var failure: Option[Throwable] = None

  def hasRoom: Boolean =
    queued.get < maxQueued

  def isIdle: Boolean =
    queue.isEmpty

  def offer(operation: Operation): Unit = {
    queued.incrementAndGet()
    queue.offer(operation)
    if (!isHeld) wake()
  }

  /**
    * Returns the next operation, or null if there is none.
    */
  def poll(): Operation = {
    val operation = queue.poll()
    if (operation ne null) decrementQueued()
    operation
  }

  private def decrementQueued(): Unit = {
    queued.decrementAndGet()
    ()
  }

  def drain(): List[Operation] = {
    val operations = ListBuffer.empty[Operation]
    var operation = poll()
    while (operation ne null) {
      operations += operation
      operation = poll()
    }
    operations.result()
  }

  /**
    * Invokes the callback the next time [[wake]] is used.
    */
  def park(callback: Either[Throwable, Unit] => Unit): Unit =
    writer.set(callback)

  def wake(): Unit =
    if (writer.get ne null) {
      val callback = writer.getAndSet(null)
      if (callback ne null) callback(Node.unit)
    }

  /**
    * Stops [[offer]] from using [[wake]] until [[release]] is used.
    */
  def hold(): Unit =
    if (!isHeld) isHeld = true

  def release(): Unit = {
    if (isHeld) isHeld = false
    if (!isIdle) wake()
  }

  /**
    * Invokes the callback once there is room for another operation.
    */
  def waitForRoom(callback: Either[Throwable, Unit] => Unit): Node.Waiting = {
    val waiter = new Node.Waiting(callback)
    waiting.offer(waiter)
    releaseWaiting()
    waiter
  }

  /**
    * Lets as many waiting operations continue as there is room for.
    */
  def releaseWaiting(): Unit =
    if (!waiting.isEmpty) releaseWaiting(maxQueued - queued.get)

  def releaseWaiting(count: Int): Unit = {
    var remaining = count
    while (remaining > 0) {
      val waiter = waiting.poll()
      if (waiter eq null) remaining = 0
      else if (waiter.release()) remaining -= 1
    }
  }

  /**
    * Completes operations past their deadline using the specified function,
    * and returns the nanoseconds left for the first of the other operations.
    */
  def expire(now: Long, timeout: Long)(complete: Operation => Unit): Long = {
    var next = timeout

    def expire(operation: Operation): Unit =
      if (!operation.isDone) {
        val remaining = operation.deadline - now
        if (remaining <= 0) complete(operation)
        else next = math.min(next, remaining)
      }

    val sent = inFlight.iterator
    while (sent.hasNext)
      expire(sent.next())

    val unsent = queue.iterator
    while (unsent.hasNext) {
      val operation = unsent.next()
      expire(operation)
      // Nothing else removes these when the node is not connected
      if (operation.isDone && queue.remove(operation)) decrementQueued()
    }

    releaseWaiting()
    next
  }
}

private[spies] object Node {
  private val unit: Either[Throwable, Unit] = Right(())

  /**
    * Where to find a node.
    *
    * @param address the address as configured or discovered
    * @param ip the IP address of the host, if it was discovered
    */
  final case class Endpoint(address: SocketAddress[Host], ip: Option[IpAddress])

  /**
    * An operation waiting for room in the queue.
    */
  final class Waiting(callback: Either[Throwable, Unit] => Unit) extends AtomicBoolean {
    def cancel(): Unit =
      set(true)

    def release(): Boolean = {
      val released = compareAndSet(false, true)
      if (released) callback(Node.unit)
      released
    }
  }
}
