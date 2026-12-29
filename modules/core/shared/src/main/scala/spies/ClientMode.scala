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

/**
  * Determines how a client finds the nodes of a cluster.
  */
sealed abstract class ClientMode

object ClientMode {

  /**
    * Uses [[ClientMode.Dynamic]] for a single address with `.cfg.` in the
    * host name, like the configuration endpoints of Amazon ElastiCache, and
    * [[ClientMode.Static]] otherwise.
    */
  case object Auto extends ClientMode

  /**
    * Discovers the nodes from the configuration endpoint of an Amazon
    * ElastiCache cluster, and keeps track of nodes being added, removed
    * or replaced.
    *
    * Requires exactly one address, which is the configuration endpoint.
    */
  case object Dynamic extends ClientMode

  /**
    * Uses the specified addresses as the nodes.
    */
  case object Static extends ClientMode
}
