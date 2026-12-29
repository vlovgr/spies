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
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.io.net.SocketOption
import munit.CatsEffectSuite
import scala.concurrent.duration.*

final class MemcachedBuilderSpec extends CatsEffectSuite {
  val one = SocketAddress(host"one.example.com", port"11211")
  val two = SocketAddress(host"two.example.com", port"11211")

  val builder: MemcachedBuilder[IO] =
    MemcachedBuilder[IO](one, two)

  test("defaults") {
    assertEquals(builder.addresses.toList, List[SocketAddress[Host]](one, two))
    assert(builder.auth.isEmpty)
    assertEquals(builder.authTimeout, 1.second)
    assertEquals(builder.clientMode, ClientMode.Auto)
    assertEquals(builder.connectTimeout, 5.seconds)
    assert(builder.connectionObserver.isEmpty)
    assertEquals(builder.discoveryInterval, 60.seconds)
    assertEquals(builder.failureMode, FailureMode.Redistribute)
    assertEquals(builder.hashAlgorithm, HashAlgorithm.Native)
    assertEquals(builder.maxInFlight, None)
    assertEquals(builder.maxQueued, 16384)
    assertEquals(builder.maxReconnectDelay, 30.seconds)
    assertEquals(builder.maxValueSize, 20971520)
    assertEquals(builder.nodeLocator, NodeLocator.ArrayModulo)
    assertEquals(builder.operationTimeout, 2500.millis)
    assertEquals(builder.socketOptions, Nil)
  }

  test("ketama") {
    val ketama = MemcachedBuilder.ketama[IO](one, two)
    assertEquals(ketama.addresses.toList, List[SocketAddress[Host]](one, two))
    assertEquals(ketama.hashAlgorithm, HashAlgorithm.Ketama)
    assertEquals(ketama.nodeLocator, NodeLocator.Ketama)
  }

  test("localhost") {
    assertEquals(
      MemcachedBuilder.localhost[IO].addresses.toList,
      List[SocketAddress[Host]](SocketAddress(host"localhost", port"11211"))
    )
  }

  test("isDynamic") {
    val endpoint = SocketAddress(host"example.abcdef.cfg.use1.cache.amazonaws.com", port"11211")

    assert(!builder.isDynamic)
    assert(!builder.withAddresses(one).isDynamic)
    assert(builder.withAddresses(endpoint).isDynamic)
    assert(!builder.withAddresses(endpoint, two).isDynamic)
    assert(!builder.withAddresses(endpoint).withClientMode(ClientMode.Static).isDynamic)
    assert(builder.withAddresses(one).withClientMode(ClientMode.Dynamic).isDynamic)
  }

  test("settings can be changed") {
    val observer =
      new ConnectionObserver[IO] {
        override def connectionEstablished(address: SocketAddress[Host], attempts: Int): IO[Unit] = IO.unit
        override def connectionFailed(address: SocketAddress[Host], cause: Throwable): IO[Unit] = IO.unit
        override def connectionLost(address: SocketAddress[Host], cause: Throwable): IO[Unit] = IO.unit
      }

    val casRetryPolicy = CasRetryPolicy.default[IO]
    val socketOptions = List(SocketOption.keepAlive(true))
    val transcoder = Transcoder.raw[IO]

    val changed =
      builder
        .withAddresses(two)
        .withAuth("username", "password")
        .withAuthTimeout(1.minute)
        .withCasRetryPolicy(casRetryPolicy)
        .withClientMode(ClientMode.Static)
        .withConnectTimeout(2.minutes)
        .withConnectionObserver(observer)
        .withDiscoveryInterval(3.minutes)
        .withFailureMode(FailureMode.Retry)
        .withHashAlgorithm(HashAlgorithm.Crc)
        .withMaxInFlight(1)
        .withMaxQueued(2)
        .withMaxReconnectDelay(4.minutes)
        .withMaxValueSize(3)
        .withNodeLocator(NodeLocator.Ketama)
        .withOperationTimeout(5.minutes)
        .withSocketOptions(socketOptions)
        .withTranscoder(transcoder)

    assertEquals(changed.addresses.toList, List[SocketAddress[Host]](two))
    assertEquals(changed.auth.map(auth => (auth.username, auth.password)), Some(("username", "password")))
    assertEquals(changed.authTimeout, 1.minute)
    assertEquals(changed.casRetryPolicy, casRetryPolicy)
    assertEquals(changed.clientMode, ClientMode.Static)
    assertEquals(changed.connectTimeout, 2.minutes)
    assertEquals(changed.connectionObserver, Some(observer))
    assertEquals(changed.discoveryInterval, 3.minutes)
    assertEquals(changed.failureMode, FailureMode.Retry)
    assertEquals(changed.hashAlgorithm, HashAlgorithm.Crc)
    assertEquals(changed.maxInFlight, Some(1))
    assertEquals(changed.maxQueued, 2)
    assertEquals(changed.maxReconnectDelay, 4.minutes)
    assertEquals(changed.maxValueSize, 3)
    assertEquals(changed.nodeLocator, NodeLocator.Ketama)
    assertEquals(changed.operationTimeout, 5.minutes)
    assertEquals(changed.socketOptions, socketOptions)
    assertEquals(changed.transcoder, transcoder)
  }

  test("invalid settings") {
    List(
      builder.withAuthTimeout(0.seconds) -> "authTimeout has to be positive, but was 0 seconds",
      builder.withConnectTimeout((-1).second) -> "connectTimeout has to be positive, but was -1 seconds",
      builder.withDiscoveryInterval(0.seconds) -> "discoveryInterval has to be positive, but was 0 seconds",
      builder.withMaxReconnectDelay(0.seconds) -> "maxReconnectDelay has to be positive, but was 0 seconds",
      builder.withOperationTimeout(0.seconds) -> "operationTimeout has to be positive, but was 0 seconds",
      builder.withMaxInFlight(0) -> "maxInFlight has to be positive, but was 0",
      builder.withMaxQueued(-1) -> "maxQueued has to be positive, but was -1",
      builder.withMaxValueSize(0) -> "maxValueSize has to be positive, but was 0",
      builder.withNodeLocator(NodeLocator.ketama(KetamaKeyFormat.Spymemcached, Map(one -> 0))) ->
        "the weight of one.example.com:11211 has to be positive, but was 0",
      builder.withClientMode(ClientMode.Dynamic) ->
        "ClientMode.Dynamic requires a single address, but there were 2"
    ).traverse_ { case (builder, message) =>
      builder.build.use_.interceptMessage[MemcachedError](message)
    }
  }

  test("toString doesn't include credentials") {
    val withAuth = builder.withAuth("username", "password")
    assertEquals(withAuth.toString, "MemcachedBuilder(one.example.com:11211, two.example.com:11211)")
    assertEquals(withAuth.auth.map(_.toString), Some("Auth(<hidden>)"))
  }
}
