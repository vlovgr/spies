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
  * Determines what happens with operations for a node which is not connected.
  *
  * Operations already sent when a connection is lost always fail, and are never
  * sent again, since the node might have received them.
  */
sealed abstract class FailureMode

object FailureMode {

  /**
    * Operations fail right away.
    */
  case object Cancel extends FailureMode

  /**
    * Operations are sent to one of the other nodes.
    *
    * If no other node is connected, operations wait for
    * the node to be connected again.
    */
  case object Redistribute extends FailureMode

  /**
    * Operations wait for the node to be connected again.
    */
  case object Retry extends FailureMode
}
