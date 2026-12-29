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
import scala.concurrent.duration.*

final class ContainerMemcachedAuthSpec extends ContainerMemcachedSuite {
  def authContainer: Resource[IO, MemcachedContainer] =
    MemcachedContainer.resource(
      options = List("-Y", "/auth"),
      files = Map("/auth" -> "username:password\n")
    )

  override def container: Resource[IO, Memcached[IO]] =
    authContainer.flatMap { container =>
      configure(MemcachedBuilder[IO](container.address))
        .withAuth("username", "password")
        .build
    }

  test("authentication fails with the wrong password") {
    authContainer
      .flatMap { container =>
        MemcachedBuilder[IO](container.address)
          .withAuth("username", "wrong")
          .withFailureMode(FailureMode.Cancel)
          .build
      }
      .use { memcached =>
        memcached.set("key", 1, 1.minute).intercept[MemcachedError].map { error =>
          assert(
            error.cause.exists(_.getMessage == "unable to authenticate: CLIENT_ERROR authentication failure"),
            error.cause
          )
        }
      }
  }
}
