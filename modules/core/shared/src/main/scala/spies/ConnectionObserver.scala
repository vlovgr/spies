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

package spies

import com.comcast.ip4s.Host
import com.comcast.ip4s.SocketAddress

/**
  * Observes the connections of a client, for example for logging.
  *
  * The functions are run one at a time, in the order the events happened.
  * They never delay other operations, and any errors raised are ignored.
  */
trait ConnectionObserver[F[_]] {

  /**
    * Run when a connection has been established.
    *
    * @param address the address of the node
    * @param attempts the number of attempts made, starting at 1
    */
  def connectionEstablished(address: SocketAddress[Host], attempts: Int): F[Unit]

  /**
    * Run when an attempt to establish a connection has failed.
    *
    * @param address the address of the node
    * @param cause the reason why the attempt failed
    */
  def connectionFailed(address: SocketAddress[Host], cause: Throwable): F[Unit]

  /**
    * Run when an established connection has been lost.
    *
    * This does not include connections closed by the client itself,
    * because the client is closed, or the node is no longer used.
    *
    * @param address the address of the node
    * @param cause the reason why the connection was lost
    */
  def connectionLost(address: SocketAddress[Host], cause: Throwable): F[Unit]
}
