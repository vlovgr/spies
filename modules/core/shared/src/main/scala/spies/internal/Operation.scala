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

import java.util.concurrent.atomic.AtomicInteger
import spies.internal.Ascii.Reply
import spies.internal.Ascii.Request

/**
  * A request which is waiting to be sent, or for the reply to arrive.
  *
  * Several fibers might try to complete an operation at the same time,
  * for example when the reply arrives just as the operation times out.
  * Only the first one will succeed.
  *
  * @param key the key of the request, or null if it's meant for a specific node
  * @param hash the hash of the key
  * @param deadline the value of `System.nanoTime` when the operation times out
  */
private[spies] final class Operation(
  val key: String,
  val hash: Long,
  val request: Request,
  val deadline: Long,
  callback: Either[Throwable, Reply] => Unit
) extends AtomicInteger(Operation.Queued) {
  @volatile private var listener: Either[Throwable, Unit] => Unit = null

  /**
    * The write which included the last part of the request.
    */
  @volatile var write: Operation.Write = null

  /**
    * Returns `true` if the operation should be sent. Afterwards,
    * the operation can no longer be dropped, only completed.
    */
  def send(): Boolean =
    compareAndSet(Operation.Queued, Operation.Sent)

  /**
    * Returns `true` if the operation will not be sent.
    */
  def drop(): Boolean =
    compareAndSet(Operation.Queued, Operation.Done)

  def complete(reply: Reply): Unit =
    if (getAndSet(Operation.Done) != Operation.Done) {
      callback(Right(reply))
      val done = listener
      if (done ne null) done(Operation.unit)
    }

  def isDone: Boolean =
    get == Operation.Done

  /**
    * Invokes the callback once the operation is done.
    */
  def onDone(callback: Either[Throwable, Unit] => Unit): Unit = {
    listener = callback
    if (isDone) callback(Operation.unit)
  }
}

private[spies] object Operation {
  private final val Queued = 0
  private final val Sent = 1
  private final val Done = 2

  private val unit: Either[Throwable, Unit] = Right(())

  /**
    * A write to a socket, which includes one or more requests.
    */
  final class Write {

    /**
      * The value of `System.nanoTime` when the write finished, or 0 if it hasn't.
      */
    @volatile var finishedAt: Long = 0L
  }
}
