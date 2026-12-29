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
  * Determines how nodes are named when deciding their positions for Ketama.
  *
  * All clients using the same nodes should also use the same format.
  */
sealed abstract class KetamaKeyFormat

object KetamaKeyFormat {

  /**
    * Uses the host name as specified, followed by
    * the port unless it's the default port 11211.
    */
  case object Libmemcached extends KetamaKeyFormat

  /**
    * Uses the resolved IP address, followed by the port.
    */
  case object Spymemcached extends KetamaKeyFormat
}
