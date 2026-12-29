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
import cats.effect.std.Queue
import cats.syntax.all.*
import com.comcast.ip4s.*
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scodec.bits.ByteVector
import spies.ConnectionObserver
import spies.FailureMode
import spies.Memcached
import spies.MemcachedBuilder
import spies.MemcachedError
import spies.Transcoder

/**
  * Tests the client using fake servers.
  *
  * Keys are a single character, and the default node locator then uses the code modulo the
  * number of nodes. With two nodes, `b`, `d` and `f` use the first, and `a`, `c` and `e` the second.
  */
final class ClusterSpec extends CatsEffectSuite {
  def builder(server: FakeServer, servers: FakeServer*): MemcachedBuilder[IO] =
    MemcachedBuilder[IO](server.address, servers.map(_.address)*)
      .withMaxReconnectDelay(100.millis)
      .withTranscoder(Transcoder.raw)

  /**
    * Uses a client which is connected to a fake server.
    */
  def connected[A](
    settings: MemcachedBuilder[IO] => MemcachedBuilder[IO] = identity
  )(
    f: ((Memcached[IO], FakeServer, FakeServer.Connection)) => IO[A]
  ): IO[A] =
    FakeServer.resource().use { server =>
      settings(builder(server)).build.use { memcached =>
        server.accept.flatMap(connection => f((memcached, server, connection)))
      }
    }

  /**
    * Uses a client which is connected to two fake servers.
    */
  def connectedToTwo[A](
    settings: MemcachedBuilder[IO] => MemcachedBuilder[IO] = identity
  )(
    f: ((Memcached[IO], FakeServer, FakeServer.Connection, FakeServer.Connection)) => IO[A]
  ): IO[A] =
    FakeServer.resource().product(FakeServer.resource()).use { case (server1, server2) =>
      settings(builder(server1, server2)).build.use { memcached =>
        (server1.accept, server2.accept).flatMapN((first, second) => f((memcached, server1, first, second)))
      }
    }

  def delete(memcached: Memcached[IO], key: String): Resource[IO, IO[Boolean]] =
    memcached.delete(key).attempt.background.map(_.flatMap(_.embedNever).rethrow)

  def interceptError(reason: String)(result: IO[Any]): IO[MemcachedError] =
    result.intercept[MemcachedError].map { error =>
      assert(error.message.endsWith(s"failed: $reason"), error.message)
      error
    }

  /**
    * Returns an observer, along with the events so far as strings.
    */
  def observer: IO[(ConnectionObserver[IO], IO[String])] =
    Queue.unbounded[IO, String].map { events =>
      val observer =
        new ConnectionObserver[IO] {
          override def connectionEstablished(address: SocketAddress[Host], attempts: Int): IO[Unit] =
            events.offer(s"established $address after $attempts")

          override def connectionFailed(address: SocketAddress[Host], cause: Throwable): IO[Unit] =
            events.offer(s"failed $address: ${cause.getMessage}")

          override def connectionLost(address: SocketAddress[Host], cause: Throwable): IO[Unit] =
            events.offer(s"lost $address: ${cause.getMessage}")
        }

      (observer, events.take.timeout(10.seconds))
    }

  /**
    * Waits until the client uses the second connection to the server, given the
    * events since the client was built. The server accepts connections before that.
    */
  def establishedAgain(server: FakeServer, event: IO[String]): IO[Unit] =
    event.iterateUntil(_ == s"established ${server.address} after 1").replicateA_(2)

  test("building doesn't require the nodes to be available") {
    FakeServer.unusedAddress.flatMap { address =>
      MemcachedBuilder[IO](address).withOperationTimeout(300.millis).build.use { memcached =>
        interceptError("timed out after 300 milliseconds")(memcached.get[Int]("a"))
      }
    }
  }

  test("operations wait until connected") {
    FakeServer.unusedAddress.flatMap { address =>
      val builder =
        MemcachedBuilder[IO](address)
          .withMaxReconnectDelay(100.millis)
          .withOperationTimeout(20.seconds)

      builder.build.flatMap(delete(_, "a")).use { result =>
        IO.sleep(100.millis) >> FakeServer.resource(address.port).use { server =>
          server.accept.flatMap { connection =>
            connection.expect("delete a\r\n") >>
              connection.reply("DELETED\r\n") >>
              result.assertEquals(true)
          }
        }
      }
    }
  }

  test("sent operations fail when the connection is lost, and are not sent again") {
    connected() { case (memcached, server, connection) =>
      delete(memcached, "a").use { result =>
        connection.expect("delete a\r\n") >>
          connection.close >>
          interceptError(s"the connection to ${server.address} was lost")(result).map { error =>
            assertEquals(error.cause.map(_.getMessage), Some(s"${server.address} closed the connection"))
          }
      } >> server.accept.flatMap { connection =>
        delete(memcached, "b").use { result =>
          connection.expect("delete b\r\n") >>
            connection.reply("DELETED\r\n") >>
            result.assertEquals(true)
        }
      }
    }
  }

  test("FailureMode.Cancel") {
    observer.flatMap { case (observer, event) =>
      connectedToTwo(
        _.withConnectionObserver(observer)
          .withFailureMode(FailureMode.Cancel)
          .withMaxInFlight(1)
          .withMaxReconnectDelay(1.second)
      ) { case (memcached, server, first, second) =>
        delete(memcached, "b").product(delete(memcached, "d")).use { case (b, d) =>
          for {
            _ <- first.receive("delete b\r\n".length)
            _ <- first.close
            _ <- List(b, d).parTraverse_(_.intercept[MemcachedError])
            error <- interceptError(s"${server.address} is not connected")(memcached.delete("f"))
            _ <- IO(
              assertEquals(error.cause.map(_.getMessage), Some(s"${server.address} closed the connection"))
            )
            _ <- second.expectNothing
            first <- server.accept
            _ <- establishedAgain(server, event)
            _ <- delete(memcached, "f").use { result =>
              first.expect("delete f\r\n") >>
                first.reply("DELETED\r\n") >>
                result.assertEquals(true)
            }
          } yield ()
        }
      }
    }
  }

  test("FailureMode.Redistribute") {
    observer.flatMap { case (observer, event) =>
      connectedToTwo(
        _.withConnectionObserver(observer)
          .withFailureMode(FailureMode.Redistribute)
          .withMaxInFlight(1)
          .withMaxReconnectDelay(1.second)
      ) { case (memcached, server, first, second) =>
        delete(memcached, "b").use { b =>
          for {
            _ <- first.expect("delete b\r\n")
            _ <- delete(memcached, "d").use { d =>
              for {
                _ <- first.expectNothing
                _ <- first.close
                _ <- interceptError(s"the connection to ${server.address} was lost")(b)
                _ <- second.expect("delete d\r\n")
                _ <- second.reply("DELETED\r\n")
                _ <- d.assertEquals(true)
              } yield ()
            }
            _ <- delete(memcached, "f").use { f =>
              second.expect("delete f\r\n") >>
                second.reply("DELETED\r\n") >>
                f.assertEquals(true)
            }
            first <- server.accept
            _ <- establishedAgain(server, event)
            _ <- delete(memcached, "f").use { f =>
              first.expect("delete f\r\n") >>
                first.reply("DELETED\r\n") >>
                f.assertEquals(true)
            }
          } yield ()
        }
      }
    }
  }

  test("FailureMode.Retry") {
    connectedToTwo(
      _.withFailureMode(FailureMode.Retry).withMaxInFlight(1)
    ) { case (memcached, server, first, second) =>
      delete(memcached, "b").use { b =>
        for {
          _ <- first.expect("delete b\r\n")
          _ <- delete(memcached, "d").use { d =>
            for {
              _ <- first.expectNothing
              _ <- first.close
              _ <- interceptError(s"the connection to ${server.address} was lost")(b)
              first <- server.accept
              _ <- first.expect("delete d\r\n")
              _ <- first.reply("DELETED\r\n")
              _ <- d.assertEquals(true)
              _ <- second.expectNothing
            } yield ()
          }
        } yield ()
      }
    }
  }

  test("operations are sent to other nodes if a node can't be reached at first") {
    FakeServer.unusedAddress.product(IO(FakeServer.resource())).flatMap { case (address, server) =>
      server.use { server =>
        MemcachedBuilder[IO](address, server.address).withOperationTimeout(20.seconds).build.use { memcached =>
          server.accept.flatMap { connection =>
            delete(memcached, "b").use { result =>
              connection.expect("delete b\r\n") >>
                connection.reply("DELETED\r\n") >>
                result.assertEquals(true)
            }
          }
        }
      }
    }
  }

  test("operations time out without a reply") {
    connected(_.withOperationTimeout(300.millis)) { case (memcached, _, connection) =>
      for {
        timed <- interceptError("timed out after 300 milliseconds")(memcached.get[Int]("a")).timed
        _ <- IO(assert(timed._1 >= 300.millis && timed._1 < 2.seconds, timed._1))
        _ <- connection.expect("get a\r\n")
        // The late reply has to be ignored, and not be used for something else
        _ <- memcached.get[ByteVector]("b").background.use { result =>
          connection.expect("get b\r\n") >>
            connection.reply("VALUE a 0 1\r\n1\r\nEND\r\nVALUE b 0 1\r\n2\r\nEND\r\n") >>
            result.flatMap(_.embedNever).assertEquals(Some(ByteVector('2')))
        }
      } yield ()
    }
  }

  test("the client reconnects when a node stops responding") {
    observer.flatMap { case (observer, event) =>
      connected(_.withConnectionObserver(observer).withOperationTimeout(300.millis)) {
        case (memcached, server, connection) =>
          for {
            _ <- event.assertEquals(s"established ${server.address} after 1")
            _ <- interceptError("timed out after 300 milliseconds")(memcached.delete("a"))
            _ <- event.assertEquals(
              s"lost ${server.address}: ${server.address} has not responded for 5 seconds"
            )
            _ <- connection.expect("delete a\r\n")
            _ <- connection.expectClosed
            _ <- server.accept
          } yield ()
      }
    }
  }

  test("canceling a sent operation waits for the reply") {
    connected() { case (memcached, _, connection) =>
      for {
        fiber <- memcached.delete("a").start
        _ <- connection.expect("delete a\r\n")
        canceled <- IO.deferred[Unit]
        _ <- (fiber.cancel >> canceled.complete(())).start
        _ <- IO.sleep(200.millis)
        _ <- canceled.tryGet.assertEquals(None)
        _ <- connection.reply("DELETED\r\n")
        _ <- canceled.get.timeout(1.second)
      } yield ()
    }
  }

  test("canceling a sent operation doesn't wait longer than the timeout") {
    connected(_.withOperationTimeout(300.millis)) { case (memcached, _, connection) =>
      for {
        fiber <- memcached.delete("a").start
        _ <- connection.expect("delete a\r\n")
        _ <- fiber.cancel.timeout(2.seconds)
      } yield ()
    }
  }

  test("canceled operations are not sent") {
    connected(_.withMaxInFlight(1)) { case (memcached, _, connection) =>
      delete(memcached, "a").use { a =>
        for {
          _ <- connection.expect("delete a\r\n")
          b <- memcached.delete("b").start
          _ <- connection.expectNothing
          _ <- b.cancel.timeout(1.second)
          _ <- delete(memcached, "c").use { c =>
            for {
              _ <- connection.reply("DELETED\r\n")
              _ <- a.assertEquals(true)
              _ <- connection.expect("delete c\r\n")
              _ <- connection.reply("NOT_FOUND\r\n")
              _ <- c.assertEquals(false)
            } yield ()
          }
        } yield ()
      }
    }
  }

  test("operations wait when there are maxQueued operations already") {
    connected(_.withMaxInFlight(1).withMaxQueued(2)) { case (memcached, _, connection) =>
      val keys = ('a' to 'z').toList.map(_.toString)

      keys.parTraverse(memcached.delete).background.use { results =>
        keys.traverse_(_ =>
          connection.expect("delete ") >> connection.receive(3) >> connection.reply("DELETED\r\n")
        ) >>
          results.flatMap(_.embedNever).assertEquals(keys.as(true))
      }
    }
  }

  test("operations waiting for room use another node when the connection is lost") {
    connectedToTwo(
      _.withMaxInFlight(1).withMaxQueued(1).withMaxReconnectDelay(1.minute)
    ) { case (memcached, _, first, second) =>
      val keys = List("b", "d", "f", "h", "j", "l", "n", "p")

      keys.parTraverse(memcached.delete(_).attempt).background.use { results =>
        for {
          _ <- first.receive("delete b\r\n".length)
          _ <- first.expectNothing
          _ <- first.close
          _ <- (second.receive("delete b\r\n".length) >> second.reply("DELETED\r\n")).replicateA_(7)
          results <- results.flatMap(_.embedNever)
          _ <- IO(assertEquals(results.count(_ == Right(true)), 7, results))
        } yield ()
      }
    }
  }

  test("operations time out when waiting for room in the queue") {
    connected(
      _.withMaxInFlight(1).withMaxQueued(1).withOperationTimeout(300.millis)
    ) { case (memcached, _, _) =>
      List("a", "b", "c", "d").parTraverse_ { key =>
        interceptError("timed out after 300 milliseconds")(memcached.delete(key)).timeout(2.seconds)
      }
    }
  }

  test("invalid keys are never sent") {
    connected() { case (memcached, _, connection) =>
      val errors =
        List(
          "" -> "the key is empty",
          "a" * 251 -> "the key is 251 bytes, and the maximum is 250 bytes",
          "a b" -> "the key contains a space, line break, or null character",
          "a\r\nflush_all" -> "the key contains a space, line break, or null character"
        )

      errors.traverse_ { case (key, reason) =>
        interceptError(reason)(memcached.get[Int](key)) >>
          interceptError(reason)(memcached.set(key, 1, 1.minute)) >>
          interceptError(reason)(memcached.delete(key)) >>
          interceptError(reason)(memcached.touch(key, 1.minute))
      } >> connection.expectNothing
    }
  }

  test("values larger than the maximum are never sent") {
    connected(_.withMaxValueSize(3)) { case (memcached, _, connection) =>
      memcached
        .set("a", "1234", 1.minute)
        .interceptMessage[MemcachedError]("the value is 4 bytes, and the maximum is 3 bytes") >>
        connection.expectNothing
    }
  }

  test("authentication") {
    observer.flatMap { case (observer, event) =>
      connected(_.withAuth("user", "pass word").withConnectionObserver(observer)) {
        case (memcached, server, connection) =>
          delete(memcached, "a").use { result =>
            for {
              _ <- connection.expect("set auth 0 0 14\r\nuser pass word\r\n")
              _ <- connection.expectNothing
              _ <- connection.reply("STO")
              _ <- connection.reply("RED\r\n")
              _ <- event.assertEquals(s"established ${server.address} after 1")
              _ <- connection.expect("delete a\r\n")
              _ <- connection.reply("DELETED\r\n")
              _ <- result.assertEquals(true)
            } yield ()
          }
      }
    }
  }

  test("authentication failures") {
    observer.flatMap { case (observer, event) =>
      connected(
        _.withAuth("user", "password")
          .withAuthTimeout(300.millis)
          .withConnectionObserver(observer)
          .withFailureMode(FailureMode.Cancel)
      ) { case (memcached, server, connection) =>
        val message = s"unable to authenticate: CLIENT_ERROR authentication failure"
        val request = "set auth 0 0 13\r\nuser password\r\n"

        delete(memcached, "a").use { result =>
          for {
            _ <- connection.expect(request)
            _ <- connection.reply("CLIENT_ERROR authentication failure\r\n")
            _ <- event.assertEquals(s"failed ${server.address}: $message")
            error <- interceptError(s"${server.address} is not connected")(result)
            _ <- IO(assertEquals(error.cause.map(_.getMessage), Some(message)))
            _ <- connection.expectClosed

            connection <- server.accept
            _ <- connection.expect(request)
            _ <- connection.close
            _ <- event.assertEquals(
              s"failed ${server.address}: the connection was closed while authenticating"
            )

            _ <- server.accept
            _ <- event.assertEquals(
              s"failed ${server.address}: unable to authenticate within 300 milliseconds"
            )
          } yield ()
        }
      }
    }
  }

  test("connecting times out") {
    observer.flatMap { case (observer, event) =>
      // The server never replies, so the authentication doesn't finish
      connected(
        _.withAuth("user", "password")
          .withAuthTimeout(1.minute)
          .withConnectionObserver(observer)
          .withConnectTimeout(300.millis)
      ) { case (_, server, connection) =>
        for {
          _ <- event.assertEquals(s"failed ${server.address}: unable to connect within 300 milliseconds")
          _ <- connection.expect("set auth 0 0 13\r\nuser password\r\n")
          _ <- connection.expectClosed
          _ <- server.accept
        } yield ()
      }
    }
  }

  test("observers are notified in order") {
    observer.flatMap { case (observer, event) =>
      connected(_.withConnectionObserver(observer)) { case (_, server, connection) =>
        for {
          _ <- event.assertEquals(s"established ${server.address} after 1")
          _ <- connection.close
          _ <- event.assertEquals(s"lost ${server.address}: ${server.address} closed the connection")
          _ <- server.accept
          _ <- event.assertEquals(s"established ${server.address} after 1")
        } yield ()
      }
    }
  }

  test("observers include the number of attempts") {
    observer.flatMap { case (observer, event) =>
      FakeServer.unusedAddress.flatMap { address =>
        val builder =
          MemcachedBuilder[IO](address)
            .withConnectionObserver(observer)
            .withMaxReconnectDelay(100.millis)

        builder.build.surround {
          event.map(event => assert(event.startsWith(s"failed $address: "), event)) >>
            FakeServer.resource(address.port).surround {
              event
                .iterateUntil(!_.startsWith("failed"))
                .map(event => assert(event.matches(s"established $address after [2-9]"), event))
            }
        }
      }
    }
  }

  test("observers which are slow or fail don't affect operations") {
    val observer =
      new ConnectionObserver[IO] {
        override def connectionEstablished(address: SocketAddress[Host], attempts: Int): IO[Unit] =
          throw new RuntimeException("connectionEstablished")

        override def connectionFailed(address: SocketAddress[Host], cause: Throwable): IO[Unit] =
          IO.raiseError(new RuntimeException("connectionFailed"))

        override def connectionLost(address: SocketAddress[Host], cause: Throwable): IO[Unit] =
          IO.never
      }

    connected(_.withConnectionObserver(observer)) { case (memcached, server, connection) =>
      connection.close >> server.accept.flatMap { connection =>
        delete(memcached, "a").use { result =>
          connection.expect("delete a\r\n") >>
            connection.reply("DELETED\r\n") >>
            result.assertEquals(true)
        }
      }
    }
  }

  test("operations fail when the client is closed") {
    val message = "the client has been closed"

    FakeServer.resource().use { server =>
      builder(server).withMaxInFlight(1).withMaxQueued(1).build.allocated.flatMap { case (memcached, close) =>
        List("a", "b", "c", "d")
          .parTraverse_(key => interceptError(message)(memcached.delete(key)))
          .background
          .use { results =>
            for {
              connection <- server.accept
              _ <- connection.receive(10)
              _ <- connection.expectNothing
              _ <- close.timeout(1.second)
              _ <- results.flatMap(_.embedNever)
              _ <- interceptError(message)(memcached.delete("e"))
              _ <- connection.expectClosed
              _ <- server.acceptNothing
            } yield ()
          }
      }
    }
  }

  test("keys are placed using the IP addresses of nodes for Ketama") {
    FakeServer.resource().product(FakeServer.resource()).use { case (first, second) =>
      val servers = Vector(first, second)
      val addresses = servers.map(server => SocketAddress(host"localhost", server.address.port))
      val builder = MemcachedBuilder.ketama[IO](addresses(0), addresses(1))
      val locator =
        Locator.ketama(
          servers.map(_.address.toString),
          Vector.empty,
          builder.hashAlgorithm
        )

      builder.build.use { memcached =>
        servers.traverse(_.accept).flatMap { connections =>
          List.tabulate(20)(n => s"key-$n").traverse_ { key =>
            delete(memcached, key).use { result =>
              val connection = connections(locator.primary(builder.hashAlgorithm.hash(key)))
              connection.expect(s"delete $key\r\n") >>
                connection.reply("DELETED\r\n") >>
                result.assertEquals(true)
            }
          }
        }
      }
    }
  }

  test("operations are sent to other nodes when all the fallbacks are the same node for Ketama") {
    observer.flatMap { case (observer, event) =>
      FakeServer.resource().product(FakeServer.resource()).use { case (first, second) =>
        val builder =
          MemcachedBuilder
            .ketama[IO](first.address, second.address)
            .withConnectionObserver(observer)
            .withMaxReconnectDelay(1.minute)

        val locator =
          Locator.ketama(
            Vector(first, second).map(_.address.toString),
            Vector.empty,
            builder.hashAlgorithm
          )

        val key =
          Iterator
            .from(0)
            .map(n => s"key-$n")
            .find { key =>
              val hash = builder.hashAlgorithm.hash(key)
              locator.primary(hash) == 0 && locator.fallbacks(key, hash).forall(_ == 0)
            }
            .get

        builder.build.use { memcached =>
          (first.accept, second.accept).flatMapN { (first, second) =>
            for {
              _ <- first.close
              _ <- event.iterateUntil(_.startsWith("lost"))
              _ <- delete(memcached, key).use { result =>
                second.expect(s"delete $key\r\n") >>
                  second.reply("DELETED\r\n") >>
                  result.assertEquals(true)
              }
            } yield ()
          }
        }
      }
    }
  }

  test("nodes with a host name which can't be found") {
    observer.flatMap { case (observer, event) =>
      FakeServer.resource().use { server =>
        val address = SocketAddress(host"does-not-exist.invalid", port"11211")

        MemcachedBuilder
          .ketama[IO](address, server.address)
          .withConnectionObserver(observer)
          .withConnectTimeout(1.second)
          .withOperationTimeout(5.seconds)
          .build
          .use { memcached =>
            server.accept.flatMap { connection =>
              List(event, event).sequence.map { events =>
                assertEquals(events.map(_.split(":")(0)).toSet.size, 2, events)
              } >> List.tabulate(20)(n => s"key-$n").traverse_ { key =>
                delete(memcached, key).use { result =>
                  connection.expect(s"delete $key\r\n") >>
                    connection.reply("DELETED\r\n") >>
                    result.assertEquals(true)
                }
              }
            }
          }
      }
    }
  }
}
