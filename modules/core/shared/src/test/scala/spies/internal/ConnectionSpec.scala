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
import fs2.io.net.Network
import java.nio.charset.StandardCharsets
import munit.CatsEffectSuite
import scala.concurrent.Promise
import scala.concurrent.duration.*
import scodec.bits.ByteVector
import spies.internal.Ascii.Reply
import spies.internal.Ascii.Request

final class ConnectionSpec extends CatsEffectSuite {
  def ascii(string: String): Array[Byte] =
    string.getBytes(StandardCharsets.US_ASCII)

  def delete(key: String): Request =
    Ascii.delete(ascii(key))

  def get(key: String): Request =
    Ascii.get(ascii(key))

  def gets(key: String): Request =
    Ascii.gets(ascii(key))

  def set(key: String, value: String): Request =
    Ascii.set(ascii(key), 0, 0, ByteVector.view(ascii(value)))

  def show(reply: Reply): String =
    reply match {
      case Reply.Value(_, flags, casId, bytes) =>
        s"Value($flags, $casId, ${new String(bytes.toArray, StandardCharsets.US_ASCII)})"
      case reply => reply.toString
    }

  /**
    * A connection from a node to a fake server.
    *
    * @param result why the connection was lost
    */
  final class Connected(
    node: Node,
    val server: FakeServer.Connection,
    val result: IO[Either[Throwable, Unit]]
  ) {
    def expectError(message: String): IO[Unit] =
      result.timeout(10.seconds).map(result => assertEquals(result.leftMap(_.getMessage), Left(message)))

    def nodeName: String =
      node.address.toString

    def send(request: Request): IO[Sent] =
      ConnectionSpec.this.send(node, request)
  }

  /**
    * A request which has been added to the queue of the node.
    */
  final class Sent(val operation: Operation, reply: Promise[Reply]) {
    def expect(expected: String): IO[Unit] =
      IO.fromFuture(IO.pure(reply.future))
        .timeout(10.seconds)
        .map(reply => assertEquals(show(reply), expected))

    def expectNothing: IO[Unit] =
      IO(assert(!reply.isCompleted))
  }

  def send(node: Node, request: Request): IO[Sent] =
    IO {
      val reply = Promise[Reply]()
      val operation =
        new Operation("key", 0L, request, Long.MaxValue, result => { reply.complete(result.toTry); () })
      node.offer(operation)
      new Sent(operation, reply)
    }

  /**
    * Adds the requests to the queue of a node, and then connects the node.
    */
  def connect(
    requests: List[Request],
    beforeWrite: IO[Unit] = IO.unit,
    maxInFlight: Int = Int.MaxValue,
    maxSilence: FiniteDuration = 1.minute,
    maxValueSize: Int = 10000000
  )(
    f: (Connected, List[Sent]) => IO[Unit]
  ): IO[Unit] =
    (
      for {
        server <- FakeServer.resource()
        node = new Node(Node.Endpoint(server.address, None), maxQueued = 1000)
        sent <- Resource.eval(requests.traverse(send(node, _)))
        socket <- Network[IO].connect(server.address)
        connection = new Connection(
          node,
          new SlowSocket(socket, beforeWrite),
          maxInFlight,
          maxSilence,
          maxValueSize
        )
        result <- connection.run.attempt.background
        accepted <- Resource.eval(server.accept)
      } yield (new Connected(node, accepted, result.flatMap(_.embedNever)), sent)
    ).use { case (connected, sent) => f(connected, sent) }

  test("requests waiting at the same time are sent together") {
    connect(List(get("a"), get("b"), set("c", "1"), delete("d"), gets("e"))) {
      case (connected, List(a, b, c, d, e)) =>
        for {
          _ <- connected.server.expect("get a b\r\nset c 0 0 1\r\n1\r\ndelete d\r\ngets e\r\n")
          _ <- connected.server.reply("VALUE b 2048 1\r\n2\r\nEND\r\nSTORED\r\nNOT_FOUND\r\n")
          _ <- a.expect("End")
          _ <- b.expect("Value(2048, 0, 2)")
          _ <- c.expect("Stored")
          _ <- d.expect("NotFound")
          _ <- e.expectNothing
          _ <- connected.server.reply("VALUE e 0 1 5\r\n3\r\nEND\r\n")
          _ <- e.expect("Value(0, 5, 3)")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  test("values can arrive in another order than the keys") {
    connect(List("a", "b", "c", "d").map(get)) {
      case (connected, List(a, b, c, d)) =>
        for {
          _ <- connected.server.expect("get a b c d\r\n")
          _ <- connected.server.reply("VALUE d 0 1\r\n4\r\nVALUE a 0 1\r\n1\r\n")
          _ <- d.expect("Value(0, 0, 4)")
          _ <- a.expect("Value(0, 0, 1)")
          _ <- b.expectNothing
          _ <- connected.server.reply("VALUE c 0 1\r\n3\r\nEND\r\n")
          _ <- b.expect("End")
          _ <- c.expect("Value(0, 0, 3)")
          e <- connected.send(get("e"))
          _ <- connected.server.expect("get e\r\n")
          _ <- connected.server.reply("END\r\n")
          _ <- e.expect("End")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  test("the same key can be requested several times") {
    connect(List("a", "b", "a").map(get)) {
      case (connected, List(a1, b, a2)) =>
        for {
          _ <- connected.server.expect("get a b a\r\n")
          _ <- connected.server.reply("VALUE a 0 1\r\n1\r\nVALUE a 0 1\r\n2\r\nEND\r\n")
          _ <- a1.expect("Value(0, 0, 1)")
          _ <- b.expect("End")
          _ <- a2.expect("Value(0, 0, 2)")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  // It's better to lose the connection than to use the wrong reply
  List(
    ("a value for another key", get("a"), "VALUE b 0 1\r\n1\r\nEND\r\n"),
    ("a reply to a store for a get", get("a"), "STORED\r\n"),
    ("a reply to a get for a store", set("a", "1"), "END\r\n"),
    ("a value for a delete", delete("a"), "VALUE a 0 1\r\n1\r\nEND\r\n"),
    ("something unknown", get("a"), "HELLO\r\n")
  ).foreach { case (title, request, reply) =>
    test(s"the connection is lost after $title") {
      connect(List(request)) { (connected, sent) =>
        for {
          _ <- connected.server.expect(encode(request))
          _ <- connected.server.reply(reply)
          _ <- connected.expectError(s"${connected.nodeName} sent an unexpected reply")
          _ <- sent.traverse_(_.expectNothing)
        } yield ()
      }
    }
  }

  def encode(request: Request): String = {
    val encoder = new Ascii.Encoder(65536)
    assert(encoder.add(request))
    new String(encoder.result().toArray, StandardCharsets.US_ASCII)
  }

  test("the connection is lost after a reply without a request") {
    connect(Nil) { (connected, _) =>
      connected.server.reply("STORED\r\n") >>
        connected.expectError(s"${connected.nodeName} sent an unexpected reply")
    }
  }

  // The node could otherwise continue by reading commands from the value
  test("the connection is lost when a store is not accepted") {
    connect(List(set("a", "1"))) { (connected, sent) =>
      for {
        _ <- connected.server.expect("set a 0 0 1\r\n1\r\n")
        _ <- connected.server.reply("CLIENT_ERROR bad data chunk\r\n")
        _ <- sent.traverse_(_.expect("Error(CLIENT_ERROR bad data chunk)"))
        _ <- connected.expectError(
          s"${connected.nodeName} did not accept a request: CLIENT_ERROR bad data chunk"
        )
      } yield ()
    }
  }

  test("the connection is kept after other errors") {
    connect(List(set("a", "1"), get("b"), delete("c"), get("d"))) {
      case (connected, List(a, b, c, d)) =>
        for {
          _ <- connected.server.expect("set a 0 0 1\r\n1\r\nget b\r\ndelete c\r\nget d\r\n")
          _ <- connected.server.reply("SERVER_ERROR out of memory storing object\r\n")
          _ <- connected.server.reply("SERVER_ERROR out of memory writing get response\r\n")
          _ <- connected.server.reply("CLIENT_ERROR bad command line format\r\nEND\r\n")
          _ <- a.expect("Error(SERVER_ERROR out of memory storing object)")
          _ <- b.expect("Error(SERVER_ERROR out of memory writing get response)")
          _ <- c.expect("Error(CLIENT_ERROR bad command line format)")
          _ <- d.expect("End")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  test("no more than maxInFlight requests are waiting for a reply") {
    connect(List("a", "b", "c", "d").map(delete), maxInFlight = 2) {
      case (connected, List(a, b, c, d)) =>
        for {
          _ <- connected.server.expect("delete a\r\ndelete b\r\n")
          _ <- connected.server.expectNothing
          _ <- connected.server.reply("DELETED\r\n")
          _ <- a.expect("Deleted")
          _ <- connected.server.expect("delete c\r\n")
          _ <- connected.server.expectNothing
          _ <- connected.server.reply("DELETED\r\nDELETED\r\n")
          _ <- b.expect("Deleted")
          _ <- c.expect("Deleted")
          _ <- connected.server.expect("delete d\r\n")
          _ <- connected.server.reply("DELETED\r\n")
          _ <- d.expect("Deleted")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  test("dropped operations are not sent") {
    connect(List("a", "b", "c").map(delete), maxInFlight = 1) {
      case (connected, List(a, b, c)) =>
        for {
          _ <- connected.server.expect("delete a\r\n")
          _ <- IO(assert(!a.operation.drop()))
          _ <- IO(assert(b.operation.drop()))
          _ <- connected.server.reply("DELETED\r\n")
          _ <- connected.server.expect("delete c\r\n")
          _ <- connected.server.reply("DELETED\r\n")
          _ <- c.expect("Deleted")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  test("large values are sent and received") {
    val value = "0123456789" * 200000

    connect(List(set("a", value), get("a"), get("b"))) {
      case (connected, List(a, b, c)) =>
        for {
          _ <- connected.server.expect(s"set a 0 0 ${value.length}\r\n$value\r\nget a b\r\n")
          _ <- connected.server.reply("STORED\r\n")
          _ <- connected.server.reply(s"VALUE a 0 ${value.length}\r\n$value\r\n")
          _ <- connected.server.reply(s"VALUE b 0 ${value.length}\r\n$value\r\nEND\r\n")
          _ <- a.expect("Stored")
          _ <- b.expect(s"Value(0, 0, $value)")
          _ <- c.expect(s"Value(0, 0, $value)")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  test("values larger than the maximum are skipped") {
    connect(List("a", "b", "c").map(get), maxValueSize = 99999) {
      case (connected, List(a, b, c)) =>
        for {
          _ <- connected.server.expect("get a b c\r\n")
          _ <- connected.server.reply(s"VALUE a 0 100000\r\n${"1" * 100000}\r\n")
          _ <- connected.server.reply(s"VALUE b 0 99999\r\n${"2" * 99999}\r\nEND\r\n")
          _ <- a.expect("Failure(the value is 100000 bytes, and the maximum is 99999 bytes,None)")
          _ <- b.expect(s"Value(0, 0, ${"2" * 99999})")
          _ <- c.expect("End")
        } yield ()
      case _ => IO(fail("unexpected number of requests"))
    }
  }

  test("the connection is lost when closed by the node, even without requests") {
    connect(Nil) { (connected, _) =>
      connected.server.close >>
        connected.expectError(s"${connected.nodeName} closed the connection")
    }
  }

  test("the connection is lost when there is no reply") {
    connect(List(get("a")), maxSilence = 300.millis) { (connected, sent) =>
      connected.server.expect("get a\r\n") >>
        connected.expectError(s"${connected.nodeName} has not responded for 300 milliseconds") >>
        sent.traverse_(_.expectNothing)
    }
  }

  test("the connection is kept without requests") {
    connect(List(get("a")), maxSilence = 1.second) { (connected, sent) =>
      for {
        _ <- connected.server.expect("get a\r\n")
        _ <- connected.server.reply("END\r\n")
        _ <- sent.traverse_(_.expect("End"))
        _ <- IO.sleep(1500.millis)
        other <- connected.send(get("b"))
        _ <- connected.server.expect("get b\r\n")
        _ <- connected.server.reply("END\r\n")
        _ <- other.expect("End")
      } yield ()
    }
  }

  test("the connection is kept while receiving a value slowly") {
    connect(List(get("a")), maxSilence = 1.second) { (connected, sent) =>
      for {
        _ <- connected.server.expect("get a\r\n")
        _ <- connected.server.reply("VALUE a 0 80\r\n")
        _ <- (connected.server.reply("1" * 10) >> IO.sleep(200.millis)).replicateA_(8)
        _ <- connected.server.reply("\r\nEND\r\n")
        _ <- sent.traverse_(_.expect(s"Value(0, 0, ${"1" * 80})"))
      } yield ()
    }
  }

  test("the connection is kept while sending a value slowly") {
    // This is sent with 8 writes, which together take longer than the maximum silence
    val value = "0123456789" * 50000

    connect(List(set("a", value)), beforeWrite = IO.sleep(200.millis), maxSilence = 1.second) {
      (connected, sent) =>
        for {
          _ <- connected.server.expect(s"set a 0 0 ${value.length}\r\n$value\r\n")
          _ <- connected.server.reply("STORED\r\n")
          _ <- sent.traverse_(_.expect("Stored"))
        } yield ()
    }
  }

  test("the connection is lost when the node does not receive anything") {
    // This is more than what the operating system could keep in memory
    val value = "0123456789" * 3000000

    connect(List(set("a", value)), maxSilence = 300.millis) { (connected, sent) =>
      connected.expectError(s"${connected.nodeName} has not responded for 300 milliseconds") >>
        sent.traverse_(_.expectNothing)
    }
  }

  test("requests are not forgotten while receiving large values") {
    val value = "0123456789" * 50000

    connect(List.fill(20)(get("a"))) { (connected, sent) =>
      for {
        _ <- connected.server.expect(s"get${" a" * 20}\r\n")
        replies = connected.server.reply(s"VALUE a 0 ${value.length}\r\n$value\r\n").replicateA_(20)
        requests = List.range(10, 30).traverse(n => connected.send(delete(s"b$n")) <* IO.sleep(1.milli))
        others <- replies &> requests
        _ <- connected.server.reply("END\r\n")
        _ <- connected.server.expect(List.range(10, 30).map(n => s"delete b$n\r\n").mkString)
        _ <- connected.server.reply("DELETED\r\n" * 20)
        _ <- sent.traverse_(_.expect(s"Value(0, 0, $value)"))
        _ <- others.traverse_(_.expect("Deleted"))
      } yield ()
    }
  }
}
