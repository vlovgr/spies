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
import cats.effect.kernel.Deferred
import cats.effect.kernel.Resource
import cats.effect.std.Queue
import com.comcast.ip4s.*
import fs2.Chunk
import fs2.Stream
import fs2.io.net.Network
import fs2.io.net.Socket
import java.nio.charset.StandardCharsets
import munit.Assertions.*
import scala.concurrent.duration.*

/**
  * A server which only does what a test asks for, one connection at a time.
  */
final class FakeServer(
  val address: SocketAddress[IpAddress],
  connections: Queue[IO, FakeServer.Connection]
) {

  /**
    * Returns the next connection, waiting for it if necessary.
    */
  def accept: IO[FakeServer.Connection] =
    connections.take.timeout(10.seconds)

  /**
    * Checks that there are no more connections for a while.
    */
  def acceptNothing: IO[Unit] =
    connections.take.flatMap(_ => IO(fail("unexpected connection"))).timeoutTo(200.millis, IO.unit)
}

object FakeServer {
  final class Connection(socket: Socket[IO], closing: Deferred[IO, Unit]) {
    def close: IO[Unit] =
      closing.complete(()).void

    /**
      * Checks that the next bytes received are the specified request.
      */
    def expect(request: String): IO[Unit] =
      receive(request.length).map(assertEquals(_, request))

    /**
      * Checks that the client closes the connection.
      */
    def expectClosed: IO[Unit] =
      socket.read(1024).handleError(_ => None).timeout(10.seconds).map(bytes => assertEquals(bytes, None))

    /**
      * Checks that nothing more is received for a while.
      */
    def expectNothing: IO[Unit] =
      socket
        .read(1024)
        .flatMap(bytes => IO(fail(s"unexpected request: ${bytes.map(decode)}")))
        .timeoutTo(200.millis, IO.unit)

    /**
      * Returns the specified number of bytes, or less if that's all there is.
      */
    def receive(length: Int): IO[String] = {
      def loop(received: List[String], remaining: Int): IO[String] =
        if (remaining <= 0) IO.pure(received.reverse.mkString)
        else
          socket.read(remaining).timeoutTo(5.seconds, IO.none).flatMap {
            case Some(bytes) => loop(decode(bytes) :: received, remaining - bytes.size)
            case None => IO.pure(received.reverse.mkString)
          }

      loop(Nil, length)
    }

    def reply(reply: String): IO[Unit] =
      socket.write(Chunk.array(reply.getBytes(StandardCharsets.ISO_8859_1)))

    private def decode(bytes: Chunk[Byte]): String =
      new String(bytes.toArray, StandardCharsets.ISO_8859_1)
  }

  /**
    * Returns a server on `127.0.0.1` with a random port, unless specified.
    */
  def resource(port: Port = port"0"): Resource[IO, FakeServer] =
    for {
      server <- Network[IO].bind(SocketAddress(ip"127.0.0.1", port))
      connections <- Resource.eval(Queue.unbounded[IO, Connection])
      _ <- server.accept
        .map { socket =>
          Stream.eval {
            IO.deferred[Unit].flatMap { closing =>
              connections.offer(new Connection(socket, closing)) >> closing.get
            }
          }
        }
        .parJoinUnbounded
        .compile
        .drain
        .background
    } yield new FakeServer(server.address.asIpUnsafe, connections)

  /**
    * Returns an address where nothing is listening.
    */
  def unusedAddress: IO[SocketAddress[IpAddress]] =
    resource().use(server => IO.pure(server.address))
}
