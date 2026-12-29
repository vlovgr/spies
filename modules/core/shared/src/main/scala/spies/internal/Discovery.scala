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
import cats.effect.kernel.Resource
import cats.effect.kernel.implicits.*
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress
import java.nio.charset.StandardCharsets
import scala.concurrent.duration.*
import scodec.bits.ByteVector
import spies.MemcachedBuilder
import spies.internal.Ascii.Reply
import spies.internal.Ascii.Request

/**
  * Finds the nodes of an Amazon ElastiCache cluster, and notices when they change.
  *
  * Every node has the configuration of the cluster, which includes all the nodes.
  */
private[spies] final class Discovery[F[_]](
  cluster: Cluster[F],
  settings: MemcachedBuilder[F]
)(
  implicit F: Async[F]
) {
  import Discovery.Configuration

  // These are only used by a single fiber at a time
  private var polls = 0
  private var version = -1L

  /**
    * Finds the nodes, and then checks for changes in the background.
    *
    * If the nodes can't be found in time, this keeps trying in the background.
    */
  def run: Resource[F, Unit] =
    Resource
      .eval(poll(settings.operationTimeout))
      .flatMap(pollAll(_).background.void)

  private def pollAll(isUpdated: Boolean): F[Unit] = {
    val interval =
      if (isUpdated) settings.discoveryInterval
      else settings.discoveryInterval.min(Discovery.maxRetryInterval)

    F.sleep(interval) >> poll(settings.connectTimeout + settings.operationTimeout).flatMap(pollAll)
  }

  /**
    * Returns `true` if the nodes are now up to date.
    */
  private def poll(timeout: FiniteDuration): F[Boolean] = {
    val update =
      F.defer {
        polls += 1
        cluster.useAny(polls)(fetch).flatMap {
          case Some(configuration) if configuration.version > version =>
            cluster.update(configuration.endpoints).flatTap { isComplete =>
              F.delay(if (isComplete) version = configuration.version)
            }
          case configuration =>
            F.pure(configuration.nonEmpty)
        }
      }

    F.timeoutTo(update, timeout, F.pure(false)).handleError(_ => false)
  }

  private def fetch(send: Request => F[Reply]): F[Option[Configuration]] = {
    def parse(reply: Reply): Option[Configuration] =
      reply match {
        case value: Reply.Value => Configuration.parse(value.bytes)
        case _ => None
      }

    send(Ascii.getConfiguration).flatMap {
      case _: Reply.Failure =>
        F.pure(none)
      case reply =>
        parse(reply) match {
          case None => send(Ascii.get(Discovery.key)).map(parse)
          case configuration => F.pure(configuration)
        }
    }
  }
}

private[spies] object Discovery {

  /**
    * The key which has the configuration with engine versions before 1.4.14.
    */
  private val key: Array[Byte] =
    "AmazonElastiCache:cluster".getBytes(StandardCharsets.US_ASCII)

  /**
    * The maximum time to wait after not being able to find the nodes.
    */
  private val maxRetryInterval: FiniteDuration = 5.seconds

  /**
    * @param version a number which increases whenever the nodes change
    * @param endpoints where to find the nodes, which is never empty
    */
  final case class Configuration(version: Long, endpoints: Vector[Node.Endpoint])

  object Configuration {

    /**
      * Returns the configuration given the version, followed by a line with
      * `<host>|<ip>|<port>` for every node. The IP address can be empty.
      */
    def parse(bytes: ByteVector): Option[Configuration] = {
      val words = bytes.decodeUtf8Lenient.trim.split("\\s+").toVector

      for {
        version <- words.headOption.flatMap(_.toLongOption)
        endpoints <- words.drop(1).traverse(parseEndpoint)
        if endpoints.nonEmpty
      } yield Configuration(version, endpoints)
    }

    private def parseEndpoint(string: String): Option[Node.Endpoint] =
      string.split("\\|", -1) match {
        case Array(host, ip, port) =>
          for {
            host <- Host.fromString(host)
            ip <- if (ip.isEmpty) Some(None) else IpAddress.fromString(ip).map(Some(_))
            port <- Port.fromString(port)
          } yield Node.Endpoint(SocketAddress(host, port), ip)
        case _ =>
          None
      }
  }
}
