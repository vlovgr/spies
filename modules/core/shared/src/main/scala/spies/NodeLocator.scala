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
  * Determines which node is used for a key, given the hash of the key.
  *
  * All clients using the same nodes should also use the same locator.
  */
sealed abstract class NodeLocator

object NodeLocator {

  /**
    * Uses the hash modulo the number of nodes.
    *
    * Most keys end up on another node when nodes are added or removed.
    */
  case object ArrayModulo extends NodeLocator

  /**
    * Uses consistent hashing, with nodes named by [[KetamaKeyFormat.Spymemcached]].
    *
    * Only a few keys end up on another node when nodes are added or removed.
    *
    * This is meant to be used with [[HashAlgorithm.Ketama]].
    */
  val Ketama: NodeLocator =
    ketama(KetamaKeyFormat.Spymemcached)

  /**
    * Returns a locator like [[NodeLocator.Ketama]] with the specified format.
    *
    * Nodes get a share of the keys according to their weight. Weights have to
    * be positive, and nodes without a specified weight have a weight of 1.
    *
    * @param keyFormat determines how nodes are named
    * @param weights the weight for each address, or empty to not use weights
    */
  def ketama(
    keyFormat: KetamaKeyFormat,
    weights: Map[SocketAddress[Host], Int] = Map.empty
  ): NodeLocator =
    KetamaNodeLocator(keyFormat, weights)

  private[spies] final case class KetamaNodeLocator(
    keyFormat: KetamaKeyFormat,
    weights: Map[SocketAddress[Host], Int]
  ) extends NodeLocator
}
