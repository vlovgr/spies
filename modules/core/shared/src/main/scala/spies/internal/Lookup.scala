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

import cats.Monad
import cats.syntax.all.*
import com.comcast.ip4s.Dns
import com.comcast.ip4s.Host
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv4Address

private[spies] object Lookup {

  /**
    * Returns the IP address of a host, preferring IPv4 by default, like Java does.
    *
    * Node.js instead returns them in any order, and `localhost` is then often an IPv6
    * address, which nodes might not listen to. The addresses are also used by
    * `NodeLocator.Ketama`, so clients have to agree on them.
    */
  def resolve[F[_]](
    host: Host,
    dns: Dns[F]
  )(
    implicit F: Monad[F]
  ): F[IpAddress] =
    host.resolveAll(dns, F).flatMap { ips =>
      ips.collectFirst { case ip: Ipv4Address if preferIpv4 => ip }.orElse(ips.headOption) match {
        case Some(ip) => F.pure(ip)
        case None => host.resolve(dns, F) // raises an error
      }
    }

  private def preferIpv4: Boolean =
    Option(System.getProperty("java.net.preferIPv6Addresses")).forall(_ == "false")
}
