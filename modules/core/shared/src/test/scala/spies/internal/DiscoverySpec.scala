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

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import java.nio.charset.StandardCharsets
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scodec.bits.ByteVector
import spies.ClientMode
import spies.Memcached
import spies.MemcachedBuilder
import spies.internal.Discovery.Configuration
import spies.internal.Node.Endpoint

/**
  * Tests discovering nodes using fake servers, which reply like described by the Amazon
  * ElastiCache documentation. See [[ClusterSpec]] for which nodes are used for keys.
  */
final class DiscoverySpec extends CatsEffectSuite {
  def parse(string: String): Option[Configuration] =
    Configuration.parse(ByteVector.view(string.getBytes(StandardCharsets.US_ASCII)))

  test("parse") {
    val one = SocketAddress(host"one.example.com", port"11211")
    val two = SocketAddress(host"two.example.com", port"11212")

    assertEquals(
      parse("12\none.example.com|10.0.0.1|11211 two.example.com|10.0.0.2|11212\n"),
      Some(Configuration(12L, Vector(Endpoint(one, Some(ip"10.0.0.1")), Endpoint(two, Some(ip"10.0.0.2")))))
    )

    assertEquals(
      parse("5000000000\r\none.example.com||11211 two.example.com|::1|11212\r\n\r\n"),
      Some(Configuration(5000000000L, Vector(Endpoint(one, None), Endpoint(two, Some(ip"::1")))))
    )
  }

  test("parse.invalid") {
    List(
      "",
      "\n",
      "12",
      "12\n",
      "one.example.com|10.0.0.1|11211",
      "x\none.example.com|10.0.0.1|11211",
      "12\none.example.com",
      "12\none.example.com|11211",
      "12\none.example.com|10.0.0.1|11211|",
      "12\n|10.0.0.1|11211",
      "12\none.example.com|10.0.0|11211",
      "12\none.example.com|10.0.0.1|",
      "12\none.example.com|10.0.0.1|65536",
      "12\none.example.com|10.0.0.1|11211 two.example.com"
    ).foreach(string => assertEquals(parse(string), None, string))
  }

  /**
    * Returns the reply with a configuration which includes the specified servers.
    */
  def configuration(version: Int, servers: FakeServer*): String =
    configuration(version, servers.map(server => s"localhost|127.0.0.1|${server.address.port}").mkString(" "))

  def configuration(version: Int, nodes: String): String = {
    val value = s"$version\n$nodes\n"
    s"CONFIG cluster 0 ${value.length}\r\n$value\r\nEND\r\n"
  }

  val request: String =
    "config get cluster\r\n"

  /**
    * Builds a client while the specified effect is run, and then uses the client.
    */
  def building[A](
    endpoint: FakeServer,
    settings: MemcachedBuilder[IO] => MemcachedBuilder[IO] = identity
  )(
    whileBuilding: IO[A]
  )(
    f: (Memcached[IO], A) => IO[Unit]
  ): IO[Unit] = {
    val builder =
      settings {
        MemcachedBuilder[IO](endpoint.address)
          .withClientMode(ClientMode.Dynamic)
          .withMaxReconnectDelay(100.millis)
      }

    whileBuilding.background.use { result =>
      builder.build.use(memcached => result.flatMap(_.embedNever).flatMap(f(memcached, _)))
    }
  }

  def servers(count: Int): Resource[IO, List[FakeServer]] =
    List.fill(count)(FakeServer.resource()).sequence

  def assertDelete(
    memcached: Memcached[IO],
    key: String,
    connection: FakeServer.Connection
  ): IO[Unit] =
    memcached.delete(key).attempt.background.use { result =>
      connection.expect(s"delete $key\r\n") >>
        connection.reply("DELETED\r\n") >>
        result.flatMap(_.embedNever).rethrow.assertEquals(true)
    }

  test("nodes are discovered while building") {
    servers(3).use {
      case endpoint :: one :: two :: Nil =>
        building(endpoint) {
          endpoint.accept.flatTap { connection =>
            connection.expect(request) >> connection.reply(configuration(1, one, two))
          }
        } { (memcached, connection) =>
          for {
            _ <- connection.expectClosed
            first <- one.accept
            second <- two.accept
            _ <- assertDelete(memcached, "a", second)
            _ <- assertDelete(memcached, "b", first)
            _ <- endpoint.acceptNothing
          } yield ()
        }
      case _ => IO(fail("unexpected number of servers"))
    }
  }

  test("nodes are discovered using a key with older versions") {
    val value = "1\nlocalhost|127.0.0.1|"

    servers(2).use {
      case endpoint :: one :: Nil =>
        building(endpoint) {
          endpoint.accept.flatTap { connection =>
            for {
              _ <- connection.expect(request)
              _ <- connection.reply("ERROR\r\n")
              _ <- connection.expect("get AmazonElastiCache:cluster\r\n")
              configuration = s"$value${one.address.port}"
              _ <- connection.reply(s"VALUE AmazonElastiCache:cluster 0 ${configuration.length}\r\n")
              _ <- connection.reply(s"$configuration\r\nEND\r\n")
            } yield ()
          }
        }((memcached, _) => one.accept.flatMap(assertDelete(memcached, "a", _)))
      case _ => IO(fail("unexpected number of servers"))
    }
  }

  test("nodes are added and removed") {
    servers(4).use {
      case endpoint :: one :: two :: three :: Nil =>
        building(endpoint, _.withDiscoveryInterval(1.second)) {
          endpoint.accept.flatTap { connection =>
            connection.expect(request) >> connection.reply(configuration(1, one, two))
          }
        } { (memcached, _) =>
          for {
            first <- one.accept
            second <- two.accept

            // The nodes take turns, and the configuration of the first one is too old
            _ <- first.expect(request)
            _ <- first.reply(configuration(0, three))
            _ <- second.expect(request)
            _ <- second.reply(configuration(2, two, three))
            _ <- first.expectClosed
            third <- three.accept

            // The connection to the node which remains is still used
            _ <- (assertDelete(memcached, "b", second), assertDelete(memcached, "a", third)).tupled
            _ <- List(one, two, three).parTraverse_(_.acceptNothing)
          } yield ()
        }
      case _ => IO(fail("unexpected number of servers"))
    }
  }

  test("nodes are connected again when the IP address changes") {
    servers(2).use {
      case endpoint :: one :: Nil =>
        building(endpoint, _.withDiscoveryInterval(1.second)) {
          endpoint.accept.flatTap { connection =>
            connection.expect(request) >> connection.reply(configuration(1, one))
          }
        } { (memcached, _) =>
          for {
            connection <- one.accept
            _ <- connection.expect(request)
            _ <- connection.reply(configuration(2, s"localhost||${one.address.port}"))
            _ <- connection.expectClosed
            _ <- one.accept.flatMap(assertDelete(memcached, "a", _))
          } yield ()
        }
      case _ => IO(fail("unexpected number of servers"))
    }
  }

  test("the configuration endpoint is used until nodes are discovered") {
    servers(2).use {
      case endpoint :: one :: Nil =>
        building(endpoint, _.withDiscoveryInterval(1.second)) {
          endpoint.accept.flatTap { connection =>
            for {
              _ <- connection.expect(request)
              _ <- connection.reply("ERROR\r\n")
              _ <- connection.expect("get AmazonElastiCache:cluster\r\n")
              _ <- connection.reply("END\r\n")
            } yield ()
          }
        } { (memcached, connection) =>
          for {
            _ <- assertDelete(memcached, "a", connection)
            _ <- connection.expect(request)
            _ <- connection.reply(configuration(1, one))
            _ <- connection.expectClosed
            _ <- one.accept.flatMap(assertDelete(memcached, "a", _))
          } yield ()
        }
      case _ => IO(fail("unexpected number of servers"))
    }
  }

  test("building doesn't wait longer than the operation timeout") {
    servers(1).use {
      case endpoint :: Nil =>
        building(endpoint, _.withOperationTimeout(300.millis))(IO.unit)((_, _) => IO.unit).timeout(2.seconds)
      case _ => IO(fail("unexpected number of servers"))
    }
  }

  test("the configuration endpoint is used again if no node is connected") {
    servers(2).use {
      case endpoint :: two :: Nil =>
        FakeServer.resource().allocated.flatMap { case (one, stop) =>
          building(endpoint, _.withDiscoveryInterval(1.second)) {
            endpoint.accept.flatTap { connection =>
              connection.expect(request) >> connection.reply(configuration(1, one))
            }
          } { (memcached, connection) =>
            for {
              _ <- connection.expectClosed
              _ <- one.accept
              _ <- stop

              // This is only used for asking, and there could be several attempts
              connection <- endpoint.accept
              _ <- connection.expect(request)
              _ <- connection.reply(configuration(2, two))
              _ <- connection.expectClosed
              _ <- two.accept.flatMap(assertDelete(memcached, "a", _))
            } yield ()
          }
        }
      case _ => IO(fail("unexpected number of servers"))
    }
  }
}
