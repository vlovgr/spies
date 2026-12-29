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

import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.Outcome
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.kernel.implicits.*
import cats.effect.std.Queue
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress
import fs2.Chunk
import fs2.io.net.Network
import fs2.io.net.Socket
import fs2.io.net.SocketOption
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import spies.ConnectionObserver
import spies.FailureMode
import spies.KetamaKeyFormat
import spies.MemcachedBuilder
import spies.MemcachedError
import spies.NodeLocator
import spies.internal.Ascii.Reply
import spies.internal.Ascii.Request
import spies.internal.Node.Endpoint

/**
  * Sends operations to the nodes of a cluster, and keeps the nodes connected.
  */
private[spies] final class Cluster[F[_]] private (
  settings: MemcachedBuilder[F],
  supervisor: Supervisor[F],
  connecting: Ref[F, Map[Node, F[Unit]]],
  events: Option[Queue[F, ConnectionObserver[F] => F[Unit]]]
)(
  implicit F: Async[F],
  network: Network[F]
) {
  import Cluster.Topology

  @volatile private var closed = false
  @volatile private var topology = Topology(Vector.empty, Locator.arrayModulo(0))

  private val timeout: Long = settings.operationTimeout.toNanos

  // The shortest time between looking for operations to expire, so they can be 1% late
  private val expireInterval: Long = math.max(timeout / 100, 1.milli.toNanos)

  // There is no need to hash keys if there will only ever be a single node
  private val isSingle: Boolean = settings.addresses.tail.isEmpty && !settings.isDynamic

  // Used to notice operations changing node while looking for those to expire
  private val moving = new AtomicInteger
  private val moved = new AtomicInteger

  /**
    * Sends a request to the node which should have the specified key.
    *
    * The request is created when there is room for it in the queue of the node.
    */
  def execute(key: String)(request: Array[Byte] => F[Request]): F[Reply] =
    F.defer {
      Ascii.encodeKey(key) match {
        case Right(bytes) =>
          val hash = if (isSingle) 0L else settings.hashAlgorithm.hash(key)
          val deadline = System.nanoTime() + timeout
          val node = target(key, hash)
          val send = request(bytes).flatMap(this.send(key, hash, _, deadline))
          if ((node eq null) || node.hasRoom) send
          else
            F.timeoutTo(
              waitForRoom(key, hash, node) >> send,
              settings.operationTimeout,
              F.pure(timedOut(node))
            )

        case Left(message) =>
          F.pure(Reply.Failure(message, None))
      }
    }

  /**
    * Allows sending requests to one of the connected nodes, taking turns between them.
    * If there is none, the requests are sent to the first of the configured addresses.
    *
    * Unlike for [[execute]], the requests are never moved to another node.
    */
  def useAny[A](turn: Int)(f: (Request => F[Reply]) => F[A]): F[A] =
    F.defer {
      val nodes = topology.nodes
      val connected = nodes.filter(_.isConnected)
      val endpoint = Endpoint(settings.addresses.head, None)

      if (connected.nonEmpty) f(sendTo(connected(turn % connected.size), _))
      else
        nodes.find(_.endpoint == endpoint) match {
          case Some(node) => f(sendTo(node, _))
          case None => useOnce(new Node(endpoint, settings.maxQueued))(f)
        }
    }

  /**
    * Allows sending requests to a node which is not part of the cluster.
    */
  private def useOnce[A](node: Node)(f: (Request => F[Reply]) => F[A]): F[A] =
    socket(node).use { socket =>
      F.race(connection(node, socket), f(sendTo(node, _))).flatMap {
        case Left(_) => F.raiseError(MemcachedError(s"disconnected from ${node.address}"))
        case Right(a) => F.pure(a)
      }
    }

  /**
    * Waits until the node has room, or until another node which has room should be used.
    */
  private def waitForRoom(
    key: String,
    hash: Long,
    node: Node
  ): F[Unit] = {
    val waitForRoom: F[Unit] =
      F.async { callback =>
        F.delay {
          val waiting = node.waitForRoom(callback)
          Some(F.delay(waiting.cancel()))
        }
      }

    waitForRoom >> F.defer {
      val current = target(key, hash)
      if ((current eq node) || (current eq null) || current.hasRoom) F.unit
      else this.waitForRoom(key, hash, current)
    }
  }

  private def send(
    key: String,
    hash: Long,
    request: Request,
    deadline: Long
  ): F[Reply] =
    F.async { callback =>
      F.delay {
        val operation = new Operation(key, hash, request, deadline, callback)
        submit(operation)
        Some(cancel(operation))
      }
    }

  private def sendTo(node: Node, request: Request): F[Reply] =
    F.async { callback =>
      F.delay {
        val operation = new Operation(null, 0L, request, System.nanoTime() + timeout, callback)
        node.offer(operation)
        Some(F.delay(operation.drop()).void)
      }
    }

  /**
    * If the request has been sent, this waits for the reply, so that
    * the outcome of the operation isn't still pending afterwards.
    */
  private def cancel(operation: Operation): F[Unit] =
    F.defer {
      if (operation.drop()) F.unit
      else F.async_(operation.onDone(_))
    }

  /**
    * Returns the node to use, or null if there is none.
    */
  private def target(key: String, hash: Long): Node =
    if (closed) null
    else {
      val topology = this.topology
      val primary = topology.nodes(topology.locator.primary(hash))

      if (primary.isAvailable) primary
      else
        settings.failureMode match {
          case FailureMode.Cancel =>
            null
          case FailureMode.Redistribute =>
            topology.locator
              .fallbacks(key, hash)
              .map(topology.nodes(_))
              .find(_.isAvailable)
              // With Ketama, all the fallbacks can be the same node
              .orElse(topology.nodes.find(_.isAvailable))
              .getOrElse(primary)
          case FailureMode.Retry =>
            primary
        }
    }

  private def submit(operation: Operation): Unit = {
    val node = target(operation.key, operation.hash)
    if (node eq null) operation.complete(unavailable(operation))
    else {
      node.offer(operation)
      // The operation could have been added after the others were moved to another node
      if (!node.isAvailable && (target(operation.key, operation.hash) ne node)) move(node)
    }
  }

  /**
    * Submits the operations waiting to be sent to the node again,
    * except for those which were meant for that specific node.
    */
  private def move(node: Node): Unit = {
    moving.incrementAndGet()
    node.drain().foreach { operation =>
      if (operation.key ne null) submit(operation)
      else operation.complete(notConnected(node))
    }
    node.releaseWaiting(Int.MaxValue)
    moved.incrementAndGet()
    moving.decrementAndGet()
    ()
  }

  private def unavailable(operation: Operation): Reply =
    if (closed) Cluster.clientClosed
    else {
      val topology = this.topology
      notConnected(topology.nodes(topology.locator.primary(operation.hash)))
    }

  private def notConnected(node: Node): Reply =
    Reply.Failure(s"${node.address} is not connected", node.failure)

  private def timedOut(node: Node): Reply =
    Reply.Failure(s"timed out after ${settings.operationTimeout}", node.failure)

  /**
    * Completes operations when they time out.
    *
    * There is a single timer for all operations, since having one for each operation
    * would be expensive. It's set for the operation which is the next one to time out.
    */
  private def expireAll: F[Unit] =
    F.delay {
      val movedBefore = moved.get
      val movingBefore = moving.get
      val now = System.nanoTime()

      val next =
        topology.nodes.foldLeft(timeout) { (next, node) =>
          math.min(next, node.expire(now, timeout)(_.complete(timedOut(node))))
        }

      val mightHaveMissed =
        movingBefore != 0 || moving.get != 0 || moved.get != movedBefore

      if (mightHaveMissed) expireInterval else math.max(next, expireInterval)
    }.flatMap(next => F.sleep(next.nanos)) >> expireAll

  /**
    * Changes the nodes, keeping the connections to those which remain.
    *
    * Returns `false` if some keys might be placed on the wrong node, since
    * an IP address couldn't be found. This should then be tried again.
    */
  def update(endpoints: Vector[Endpoint]): F[Boolean] =
    locator(endpoints).flatMap { case (locator, isComplete) =>
      F.uncancelable { _ =>
        F.delay {
          val previous = topology.nodes.map(node => node.endpoint -> node).toMap
          val current = endpoints.map { endpoint =>
            endpoint -> previous.getOrElse(endpoint, new Node(endpoint, settings.maxQueued))
          }.toMap

          topology = Topology(endpoints.map(current), locator)
          ((current -- previous.keySet).values.toList, (previous -- current.keySet).values.toList)
        }.flatMap { case (added, removed) =>
          added.traverse_(start) >> removed.parTraverse_(stop)
        }
      }.as(isComplete)
    }

  /**
    * Returns the locator for the nodes, and `false` if it needs
    * an IP address which couldn't be found, otherwise `true`.
    */
  private def locator(endpoints: Vector[Endpoint]): F[(Locator, Boolean)] =
    settings.nodeLocator match {
      case NodeLocator.KetamaNodeLocator(keyFormat, weights) if endpoints.size > 1 =>
        val ips =
          keyFormat match {
            case KetamaKeyFormat.Libmemcached => F.pure(endpoints.map(_ => none[IpAddress]))
            case KetamaKeyFormat.Spymemcached => endpoints.parTraverse(findIp)
          }

        ips.map { ips =>
          val locator =
            Locator.ketama(
              endpoints.zip(ips).map { case (Endpoint(address, _), ip) =>
                Locator.ketamaName(keyFormat, address, ip)
              },
              if (weights.isEmpty) Vector.empty
              else endpoints.map(endpoint => weights.getOrElse(endpoint.address, 1)),
              settings.hashAlgorithm
            )

          (locator, keyFormat == KetamaKeyFormat.Libmemcached || ips.forall(_.nonEmpty))
        }

      case _ =>
        F.pure((Locator.arrayModulo(endpoints.size), true))
    }

  private def findIp(endpoint: Endpoint): F[Option[IpAddress]] =
    if (endpoint.ip.nonEmpty) F.pure(endpoint.ip)
    else
      F.timeoutTo(
        resolve(endpoint.address.host).map(_.some).handleError(_ => none[IpAddress]),
        settings.connectTimeout,
        F.pure(none[IpAddress])
      )

  /**
    * Looks up the IP address of a host.
    *
    * It's not possible to cancel this, and it could take long
    * when there are issues, so canceling only stops waiting.
    */
  private def resolve(host: Host): F[IpAddress] =
    host match {
      case ip: IpAddress =>
        F.pure(ip)
      case host =>
        F.deferred[Either[Throwable, IpAddress]].flatMap { result =>
          Lookup.resolve(host, network.dns).attempt.flatMap(result.complete).start >> result.get.rethrow
        }
    }

  private def start(node: Node): F[Unit] =
    supervisor
      .supervise(connect(node, attempt = 1, failures = 0))
      .flatMap(fiber => connecting.update(_.updated(node, fiber.cancel)))

  private def stop(node: Node): F[Unit] =
    connecting.modify(fibers => (fibers - node, fibers.get(node).sequence_)).flatten >>
      F.delay {
        node.isAvailable = false
        move(node)
      }

  private def close: F[Unit] =
    F.delay { closed = true } >>
      connecting.get.flatMap(_.keys.toList.parTraverse_(stop))

  /**
    * Keeps the node connected.
    *
    * @param attempt the number of the attempt since last being connected, starting at 1
    * @param failures the number of failed attempts, also including a lost connection
    */
  private def connect(
    node: Node,
    attempt: Int,
    failures: Int
  ): F[Unit] =
    F.deferred[Boolean].flatMap { isConnected =>
      F.race(timeoutUnless(isConnected), use(node, attempt, isConnected)).void.handleErrorWith { cause =>
        isConnected.tryGet.flatMap {
          case Some(true) =>
            reconnect(node, attempt = 1, failures = 1)
          case _ =>
            F.delay(disconnected(node, cause)) >>
              notify(_.connectionFailed(node.address, cause)) >>
              reconnect(node, attempt + 1, failures + 1)
        }
      }
    }

  private def reconnect(
    node: Node,
    attempt: Int,
    failures: Int
  ): F[Unit] = {
    val delay = (1L << math.min(failures, 30)).seconds
    F.sleep(delay.min(settings.maxReconnectDelay)) >> connect(node, attempt, failures)
  }

  private def timeoutUnless(isConnected: Deferred[F, Boolean]): F[Unit] =
    F.sleep(settings.connectTimeout) >>
      isConnected
        .complete(false)
        .ifM(
          F.raiseError(MemcachedError(s"unable to connect within ${settings.connectTimeout}")),
          F.never
        )

  private def use(
    node: Node,
    attempt: Int,
    isConnected: Deferred[F, Boolean]
  ): F[Unit] =
    socket(node).use { socket =>
      F.uncancelable { poll =>
        val established =
          F.delay {
            node.failure = None
            node.isConnected = true
            node.isAvailable = true
          } >> notify(_.connectionEstablished(node.address, attempt))

        val connected =
          poll(connection(node, socket)).guaranteeCase {
            case Outcome.Errored(e) =>
              F.delay(disconnected(node, e)) >> notify(_.connectionLost(node.address, e))
            case _ =>
              F.delay {
                node.isConnected = false
                failInFlight(node, if (closed) Cluster.clientClosed else Cluster.nodeRemoved(node))
              }
          }

        isConnected.complete(true).ifM(established >> connected, poll(F.never))
      }
    }

  /**
    * Uses the connection until it's lost, and then raises the reason.
    */
  private def connection(node: Node, socket: Socket[F]): F[Unit] =
    F.defer {
      new Connection(
        node,
        socket,
        settings.maxInFlight.getOrElse(Int.MaxValue),
        settings.operationTimeout.max(Cluster.minSilence),
        settings.maxValueSize
      ).run
    }

  private def disconnected(node: Node, cause: Throwable): Unit = {
    node.failure = Some(cause)
    node.isConnected = false
    node.isAvailable = false
    failInFlight(node, Reply.Failure(s"the connection to ${node.address} was lost", Some(cause)))
    if (settings.failureMode != FailureMode.Retry) move(node)
  }

  /**
    * Fails operations which might have been received by the node.
    */
  private def failInFlight(node: Node, reply: Reply): Unit = {
    var operation = node.inFlight.poll()
    while (operation ne null) {
      operation.complete(reply)
      operation = node.inFlight.poll()
    }
  }

  private def notify(event: ConnectionObserver[F] => F[Unit]): F[Unit] =
    events.traverse_(_.offer(event))

  private def socket(node: Node): Resource[F, Socket[F]] =
    for {
      ip <- Resource.eval(currentIp(node))
      socket <- network.connect(
        SocketAddress(ip, node.address.port),
        Cluster.withNoDelay(settings.socketOptions)
      )
      _ <- settings.auth.traverse_(auth => Resource.eval(authenticate(socket, auth)))
    } yield socket

  /**
    * Returns the IP address to connect to.
    *
    * If the node couldn't be reached, it might have been replaced by a new one with
    * the same host name, so this only relies on the discovered IP address at first.
    */
  private def currentIp(node: Node): F[IpAddress] =
    node.endpoint.ip match {
      case Some(ip) if node.failure.isEmpty => F.pure(ip)
      case Some(ip) => resolve(node.address.host).handleError(_ => ip)
      case None => resolve(node.address.host)
    }

  private def authenticate(socket: Socket[F], auth: Auth): F[Unit] = {
    val request = Ascii.auth(auth.username, auth.password)

    def reply(decoder: Ascii.Decoder): F[Reply] =
      socket.read(1024).flatMap {
        case Some(bytes) =>
          F.delay {
            decoder.append(bytes)
            decoder.next()
          }.flatMap {
            case Reply.Incomplete => reply(decoder)
            case reply => F.pure(reply)
          }
        case None =>
          F.raiseError(MemcachedError("the connection was closed while authenticating"))
      }

    val authenticate =
      socket.write(Chunk.byteVector(request.bytes)) >>
        F.defer(reply(new Ascii.Decoder(maxValueSize = 0, maxCopySize = 0))).flatMap {
          case Reply.Stored => F.unit
          case Reply.Error(message) => F.raiseError[Unit](MemcachedError(s"unable to authenticate: $message"))
          case _ => F.raiseError[Unit](MemcachedError("unable to authenticate"))
        }

    F.timeoutTo(
      authenticate,
      settings.authTimeout,
      F.raiseError(MemcachedError(s"unable to authenticate within ${settings.authTimeout}"))
    )
  }
}

private[spies] object Cluster {
  private final case class Topology(nodes: Vector[Node], locator: Locator)

  /**
    * The shortest time without a reply until a connection is considered to be lost.
    */
  private val minSilence: FiniteDuration = 5.seconds

  /**
    * How long to wait before trying to find the IP addresses of nodes again.
    */
  private val updateAgain: FiniteDuration = 5.seconds

  private val clientClosed: Reply =
    Reply.Failure("the client has been closed", None)

  private def nodeRemoved(node: Node): Reply =
    Reply.Failure(s"${node.address} is no longer part of the cluster", None)

  def resource[F[_]](
    settings: MemcachedBuilder[F]
  )(
    implicit F: Async[F],
    network: Network[F]
  ): Resource[F, Cluster[F]] =
    for {
      supervisor <- Supervisor[F]
      connecting <- Resource.eval(F.ref(Map.empty[Node, F[Unit]]))
      events <- settings.connectionObserver.traverse(notifyAll(_))
      cluster <- Resource.make(F.delay(new Cluster(settings, supervisor, connecting, events)))(_.close)
      _ <- cluster.expireAll.background
      endpoints = settings.addresses.toList.toVector.map(Endpoint(_, None))
      isComplete <- Resource.eval(cluster.update(endpoints))
      _ <-
        if (settings.isDynamic) new Discovery(cluster, settings).run
        else if (isComplete) Resource.unit[F]
        else (F.sleep(updateAgain) >> cluster.update(endpoints)).iterateUntil(identity).background.void
    } yield cluster

  private def notifyAll[F[_]](
    observer: ConnectionObserver[F]
  )(
    implicit F: Async[F]
  ): Resource[F, Queue[F, ConnectionObserver[F] => F[Unit]]] =
    Resource.eval(Queue.unbounded[F, ConnectionObserver[F] => F[Unit]]).flatTap { events =>
      events.take.flatMap(event => F.defer(event(observer)).attempt).foreverM[Unit].background
    }

  private def withNoDelay(options: List[SocketOption]): List[SocketOption] =
    if (options.exists(_.key == SocketOption.NoDelay)) options
    else SocketOption.noDelay(true) :: options
}
