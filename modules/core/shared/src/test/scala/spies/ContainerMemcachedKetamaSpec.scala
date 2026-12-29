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

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*

final class ContainerMemcachedKetamaSpec extends ContainerMemcachedSuite {
  override def container: Resource[IO, Memcached[IO]] =
    List.fill(3)(MemcachedContainer.resource()).parSequence.flatMap { containers =>
      val addresses = containers.map(_.address)
      configure(MemcachedBuilder.ketama[IO](addresses.head, addresses.tail*)).build
    }
}
