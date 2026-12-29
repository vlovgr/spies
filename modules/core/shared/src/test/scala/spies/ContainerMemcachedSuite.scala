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
import munit.AnyFixture
import scala.concurrent.duration.*
import scala.util.Random
import scodec.bits.ByteVector

abstract class ContainerMemcachedSuite extends MemcachedSuite {
  def container: Resource[IO, Memcached[IO]]

  /**
    * Returns settings which also work when the containers are slow.
    */
  def configure(builder: MemcachedBuilder[IO]): MemcachedBuilder[IO] =
    builder.withOperationTimeout(20.seconds)

  val memcachedFixture: AnyFixture[Memcached[IO]] =
    ResourceSuiteLocalFixture("memcached", container)

  override def munitFixtures: Seq[AnyFixture[?]] =
    memcachedFixture +: super.munitFixtures

  override def memcached: IO[Memcached[IO]] =
    IO(memcachedFixture())

  test("concurrent operations with different sizes") {
    // Includes sizes around the maximum for values which are copied, and for a single write
    val sizes = Vector(0, 1, 100, 1000, 8191, 8192, 8193, 33000, 65000, 65535, 65536, 65537, 100000)

    memcached.flatMap { memcached =>
      List.range(0, 50).parTraverse_ { n =>
        val random = new Random(n)

        List.range(0, 10).traverse_ { m =>
          val key = s"concurrent:$n:$m"
          val value = ByteVector.view(random.nextBytes(sizes(random.nextInt(sizes.size))))

          memcached.set(key, value, 1.minute) >>
            memcached.get[ByteVector](key).assertEquals(Some(value)) >>
            memcached.delete(key).assertEquals(true) >>
            memcached.get[ByteVector](key).assertEquals(None)
        }
      }
    }
  }

  test("values which are compressed") {
    memcached.flatMap { memcached =>
      val value = "0123456789" * 200000
      memcached.set("compressed", value, 1.minute) >>
        memcached.get[String]("compressed").assertEquals(Some(value))
    }
  }

  test("values which are too large for the node") {
    memcached.flatMap { memcached =>
      val value = ByteVector.view(new Random(0L).nextBytes(2000000))
      memcached.set("too-large", value, 1.minute).intercept[MemcachedError].map { error =>
        assert(error.message.contains("SERVER_ERROR object too large for cache"), error.message)
      } >> memcached.get[ByteVector]("too-large").assertEquals(None)
    }
  }
}
