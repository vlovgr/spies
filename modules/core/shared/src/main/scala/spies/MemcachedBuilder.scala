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

import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Resource
import cats.effect.std.Random
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.io.net.Network
import fs2.io.net.SocketOption
import scala.concurrent.duration.*
import spies.internal.Auth
import spies.internal.Cluster
import spies.internal.MemcachedClient

/**
  * Settings for creating a [[Memcached]] client.
  *
  * Use [[MemcachedBuilder.apply]], [[MemcachedBuilder.ketama]], or
  * [[MemcachedBuilder.localhost]] to get started with the default
  * settings, and then [[build]] to create the client.
  */
sealed abstract class MemcachedBuilder[F[_]] {

  /**
    * The addresses of the nodes, or the address of the
    * configuration endpoint for [[ClientMode.Dynamic]].
    */
  def addresses: NonEmptyList[SocketAddress[Host]]

  def withAddresses(
    address: SocketAddress[Host],
    addresses: SocketAddress[Host]*
  ): MemcachedBuilder[F]

  private[spies] def auth: Option[Auth]

  /**
    * Sets the username and password to use for all nodes.
    *
    * This is for nodes requiring authentication with the ASCII protocol,
    * which Memcached supports since version 1.5.15 with the `-Y` option.
    *
    * Connections are not encrypted, so the password is sent as it is.
    */
  def withAuth(username: String, password: String): MemcachedBuilder[F]

  /**
    * The maximum time to wait for authentication when connecting.
    *
    * The default is 1 second.
    */
  def authTimeout: FiniteDuration

  def withAuthTimeout(authTimeout: FiniteDuration): MemcachedBuilder[F]

  /**
    * The retry policy for check-and-set (CAS) failures.
    *
    * The default is [[CasRetryPolicy.default]].
    */
  def casRetryPolicy: CasRetryPolicy[F]

  def withCasRetryPolicy(casRetryPolicy: CasRetryPolicy[F]): MemcachedBuilder[F]

  /**
    * Determines how to find the nodes.
    *
    * The default is [[ClientMode.Auto]].
    */
  def clientMode: ClientMode

  def withClientMode(clientMode: ClientMode): MemcachedBuilder[F]

  /**
    * The maximum time for each attempt to connect to a node, which
    * includes looking up the host name and authentication.
    *
    * The default is 5 seconds.
    */
  def connectTimeout: FiniteDuration

  def withConnectTimeout(connectTimeout: FiniteDuration): MemcachedBuilder[F]

  /**
    * The observer to notify about changes to connections.
    *
    * There is no observer by default.
    */
  def connectionObserver: Option[ConnectionObserver[F]]

  def withConnectionObserver(connectionObserver: ConnectionObserver[F]): MemcachedBuilder[F]

  /**
    * How often to check for added, removed or replaced nodes. This is
    * only relevant when nodes are discovered with [[ClientMode.Dynamic]].
    *
    * The default is 60 seconds.
    */
  def discoveryInterval: FiniteDuration

  def withDiscoveryInterval(discoveryInterval: FiniteDuration): MemcachedBuilder[F]

  /**
    * Determines what to do when a node is not connected.
    *
    * The default is [[FailureMode.Redistribute]].
    */
  def failureMode: FailureMode

  def withFailureMode(failureMode: FailureMode): MemcachedBuilder[F]

  /**
    * The algorithm for hashing keys, used by the [[nodeLocator]].
    *
    * The default is [[HashAlgorithm.Native]], or [[HashAlgorithm.Ketama]]
    * when using [[MemcachedBuilder.ketama]].
    */
  def hashAlgorithm: HashAlgorithm

  def withHashAlgorithm(hashAlgorithm: HashAlgorithm): MemcachedBuilder[F]

  /**
    * The maximum number of operations, for each node,
    * which have been sent and are waiting for a reply.
    *
    * There is no maximum by default.
    */
  def maxInFlight: Option[Int]

  def withMaxInFlight(maxInFlight: Int): MemcachedBuilder[F]

  /**
    * The maximum number of operations, for each node, which are encoded
    * and waiting to be sent. This limits how much memory is being used.
    *
    * Further operations wait before being encoded. The limit
    * is approximate, and might be exceeded by a few operations.
    *
    * The default is 16384.
    */
  def maxQueued: Int

  def withMaxQueued(maxQueued: Int): MemcachedBuilder[F]

  /**
    * The maximum time to wait between attempts to connect to a node.
    *
    * The time is 2 seconds after losing a connection,
    * and then doubles after every failed attempt.
    *
    * The default is 30 seconds.
    */
  def maxReconnectDelay: FiniteDuration

  def withMaxReconnectDelay(maxReconnectDelay: FiniteDuration): MemcachedBuilder[F]

  /**
    * The maximum size of values in bytes, after any compression.
    *
    * Nodes also have a maximum size, which is 1 MiB by default.
    *
    * The default is 20 MiB.
    */
  def maxValueSize: Int

  def withMaxValueSize(maxValueSize: Int): MemcachedBuilder[F]

  /**
    * Determines which node is used for a key.
    *
    * The default is [[NodeLocator.ArrayModulo]], or [[NodeLocator.Ketama]]
    * when using [[MemcachedBuilder.ketama]].
    */
  def nodeLocator: NodeLocator

  def withNodeLocator(nodeLocator: NodeLocator): MemcachedBuilder[F]

  /**
    * The maximum time for every operation, from when it's started until
    * there is a reply, including the time waiting for the node to connect.
    *
    * Functions which use several operations, like [[Memcached.update]],
    * can take longer.
    *
    * The default is 2.5 seconds.
    */
  def operationTimeout: FiniteDuration

  def withOperationTimeout(operationTimeout: FiniteDuration): MemcachedBuilder[F]

  /**
    * The options for all sockets.
    *
    * Unless specified otherwise, `SocketOption.noDelay(true)` is also used.
    */
  def socketOptions: List[SocketOption]

  def withSocketOptions(socketOptions: List[SocketOption]): MemcachedBuilder[F]

  /**
    * Determines how values are stored, for example if they are compressed.
    *
    * The default is [[Transcoder.default]].
    */
  def transcoder: Transcoder[F]

  def withTranscoder(transcoder: Transcoder[F]): MemcachedBuilder[F]

  /**
    * Returns a new client, which is closed when the resource is released.
    *
    * There is no need for the nodes to be available. The client connects in the
    * background, and connects again whenever a connection is lost. If nodes are
    * discovered, it first waits for them up to the [[operationTimeout]].
    *
    * A [[MemcachedError]] is raised if some of the settings are invalid.
    */
  def build: Resource[F, Memcached[F]]

  private[spies] final def isDynamic: Boolean =
    clientMode match {
      case ClientMode.Auto => addresses.tail.isEmpty && addresses.head.host.toString.contains(".cfg.")
      case ClientMode.Dynamic => true
      case ClientMode.Static => false
    }
}

object MemcachedBuilder {

  /**
    * Returns a new builder for the specified addresses.
    */
  def apply[F[_]](
    address: SocketAddress[Host],
    addresses: SocketAddress[Host]*
  )(
    implicit F: Async[F],
    network: Network[F]
  ): MemcachedBuilder[F] =
    MemcachedBuilderImpl(
      addresses = NonEmptyList(address, addresses.toList),
      auth = None,
      authTimeout = 1.second,
      casRetryPolicy = {
        implicit val random: Random[F] = Random.javaUtilConcurrentThreadLocalRandom[F]
        CasRetryPolicy.default[F]
      },
      clientMode = ClientMode.Auto,
      connectTimeout = 5.seconds,
      connectionObserver = None,
      discoveryInterval = 60.seconds,
      failureMode = FailureMode.Redistribute,
      hashAlgorithm = HashAlgorithm.Native,
      maxInFlight = None,
      maxQueued = 16384,
      maxReconnectDelay = 30.seconds,
      maxValueSize = 20 * 1024 * 1024,
      nodeLocator = NodeLocator.ArrayModulo,
      operationTimeout = 2500.millis,
      socketOptions = Nil,
      transcoder = Transcoder.default[F]
    )

  /**
    * Returns a new builder for the specified addresses, using Ketama consistent
    * hashing to have fewer keys move when nodes are being added or removed.
    */
  def ketama[F[_]](
    address: SocketAddress[Host],
    addresses: SocketAddress[Host]*
  )(
    implicit F: Async[F],
    network: Network[F]
  ): MemcachedBuilder[F] =
    MemcachedBuilder(address, addresses*)
      .withHashAlgorithm(HashAlgorithm.Ketama)
      .withNodeLocator(NodeLocator.Ketama)

  /**
    * Returns a new builder for `localhost` with the default port 11211.
    */
  def localhost[F[_]](
    implicit F: Async[F],
    network: Network[F]
  ): MemcachedBuilder[F] =
    MemcachedBuilder(SocketAddress(host"localhost", port"11211"))

  private final case class MemcachedBuilderImpl[F[_]](
    override val addresses: NonEmptyList[SocketAddress[Host]],
    override val auth: Option[Auth],
    override val authTimeout: FiniteDuration,
    override val casRetryPolicy: CasRetryPolicy[F],
    override val clientMode: ClientMode,
    override val connectTimeout: FiniteDuration,
    override val connectionObserver: Option[ConnectionObserver[F]],
    override val discoveryInterval: FiniteDuration,
    override val failureMode: FailureMode,
    override val hashAlgorithm: HashAlgorithm,
    override val maxInFlight: Option[Int],
    override val maxQueued: Int,
    override val maxReconnectDelay: FiniteDuration,
    override val maxValueSize: Int,
    override val nodeLocator: NodeLocator,
    override val operationTimeout: FiniteDuration,
    override val socketOptions: List[SocketOption],
    override val transcoder: Transcoder[F]
  )(
    implicit F: Async[F],
    network: Network[F]
  ) extends MemcachedBuilder[F] {
    override def withAddresses(
      address: SocketAddress[Host],
      addresses: SocketAddress[Host]*
    ): MemcachedBuilder[F] =
      copy(addresses = NonEmptyList(address, addresses.toList))

    override def withAuth(username: String, password: String): MemcachedBuilder[F] =
      copy(auth = Some(new Auth(username, password)))

    override def withAuthTimeout(authTimeout: FiniteDuration): MemcachedBuilder[F] =
      copy(authTimeout = authTimeout)

    override def withCasRetryPolicy(casRetryPolicy: CasRetryPolicy[F]): MemcachedBuilder[F] =
      copy(casRetryPolicy = casRetryPolicy)

    override def withClientMode(clientMode: ClientMode): MemcachedBuilder[F] =
      copy(clientMode = clientMode)

    override def withConnectTimeout(connectTimeout: FiniteDuration): MemcachedBuilder[F] =
      copy(connectTimeout = connectTimeout)

    override def withConnectionObserver(connectionObserver: ConnectionObserver[F]): MemcachedBuilder[F] =
      copy(connectionObserver = Some(connectionObserver))

    override def withDiscoveryInterval(discoveryInterval: FiniteDuration): MemcachedBuilder[F] =
      copy(discoveryInterval = discoveryInterval)

    override def withFailureMode(failureMode: FailureMode): MemcachedBuilder[F] =
      copy(failureMode = failureMode)

    override def withHashAlgorithm(hashAlgorithm: HashAlgorithm): MemcachedBuilder[F] =
      copy(hashAlgorithm = hashAlgorithm)

    override def withMaxInFlight(maxInFlight: Int): MemcachedBuilder[F] =
      copy(maxInFlight = Some(maxInFlight))

    override def withMaxQueued(maxQueued: Int): MemcachedBuilder[F] =
      copy(maxQueued = maxQueued)

    override def withMaxReconnectDelay(maxReconnectDelay: FiniteDuration): MemcachedBuilder[F] =
      copy(maxReconnectDelay = maxReconnectDelay)

    override def withMaxValueSize(maxValueSize: Int): MemcachedBuilder[F] =
      copy(maxValueSize = maxValueSize)

    override def withNodeLocator(nodeLocator: NodeLocator): MemcachedBuilder[F] =
      copy(nodeLocator = nodeLocator)

    override def withOperationTimeout(operationTimeout: FiniteDuration): MemcachedBuilder[F] =
      copy(operationTimeout = operationTimeout)

    override def withSocketOptions(socketOptions: List[SocketOption]): MemcachedBuilder[F] =
      copy(socketOptions = socketOptions)

    override def withTranscoder(transcoder: Transcoder[F]): MemcachedBuilder[F] =
      copy(transcoder = transcoder)

    override def build: Resource[F, Memcached[F]] =
      Resource.eval(errors.traverse_(message => F.raiseError[Unit](MemcachedError(message)))) >>
        Cluster.resource(this).map(new MemcachedClient(_, casRetryPolicy, maxValueSize, transcoder))

    private def errors: Option[String] = {
      val positiveDurations =
        List(
          "authTimeout" -> authTimeout,
          "connectTimeout" -> connectTimeout,
          "discoveryInterval" -> discoveryInterval,
          "maxReconnectDelay" -> maxReconnectDelay,
          "operationTimeout" -> operationTimeout
        ).collectFirst {
          case (name, duration) if duration <= Duration.Zero =>
            s"$name has to be positive, but was $duration"
        }

      val positiveNumbers =
        List(
          "maxInFlight" -> maxInFlight.getOrElse(1),
          "maxQueued" -> maxQueued,
          "maxValueSize" -> maxValueSize
        ).collectFirst {
          case (name, number) if number <= 0 =>
            s"$name has to be positive, but was $number"
        }

      val positiveWeights =
        nodeLocator match {
          case NodeLocator.KetamaNodeLocator(_, weights) =>
            weights.collectFirst {
              case (address, weight) if weight <= 0 =>
                s"the weight of $address has to be positive, but was $weight"
            }
          case NodeLocator.ArrayModulo =>
            None
        }

      val singleAddress =
        Option.when(clientMode == ClientMode.Dynamic && addresses.tail.nonEmpty) {
          s"ClientMode.Dynamic requires a single address, but there were ${addresses.size}"
        }

      positiveDurations
        .orElse(positiveNumbers)
        .orElse(positiveWeights)
        .orElse(singleAddress)
    }

    override def toString: String =
      s"MemcachedBuilder(${addresses.mkString_(", ")})"
  }
}
