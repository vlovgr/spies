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

import scala.concurrent.duration.*

trait Memcached[F[_]] {

  /**
    * Gets the current value for the specified key,
    * along with a function for updating the value
    * and expiry.
    *
    * The returned function is using check-and-set,
    * so it might not succeed. It returns `true` if
    * the key was updated; `false` otherwise.
    */
  def access[A](
    key: String
  )(
    implicit codec: Codec[A]
  ): F[(Option[A], (A, Duration) => F[Boolean])]

  /**
    * Sets the specified key to the provided value and
    * expiry, but only if the key is currently unset.
    *
    * Returns `true` if the specified key was set to the
    * provided value; `false` otherwise.
    */
  def add[A](
    key: String,
    value: A,
    expiry: Duration
  )(
    implicit codec: Codec[A]
  ): F[Boolean]

  /**
    * Deletes the value for the specified key.
    *
    * Returns `true` if the key was set
    * before deletion; `false` otherwise.
    */
  def delete(key: String): F[Boolean]

  /**
    * Gets the current value for the specified key.
    *
    * Returns `Some` with the current value, or
    * `None` if the key is currently unset.
    */
  def get[A](
    key: String
  )(
    implicit codec: Codec[A]
  ): F[Option[A]]

  /**
    * Gets the current value for the specified key,
    * and sets a new value and expiry.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    *
    * Returns `Some` with the current value, or
    * `None` if the key is currently unset.
    */
  def getAndSet[A](
    key: String,
    value: A,
    expiry: Duration
  )(
    implicit codec: Codec[A]
  ): F[Option[A]]

  /**
    * Gets the current value for the specified key,
    * and updates it using the provided function
    * and expiry.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    *
    * Returns `Some` with the current value, or
    * `None` if the key is currently unset.
    */
  def getAndUpdate[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[Option[A]]

  /**
    * Gets the current value for the specified key,
    * or the default value if the key is unset.
    */
  def getOrElse[A](
    key: String,
    default: => A
  )(
    implicit codec: Codec[A]
  ): F[A]

  /**
    * Updates the value for the specified key using
    * the provided function and expiry.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    *
    * Returns the value returned by the specified function.
    */
  def modify[A, B](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => (A, B)
  )(
    implicit codec: Codec[A]
  ): F[B]

  /**
    * Optionally updates the value for the specified
    * key using the provided function and expiry.
    *
    * When the provided function returns `None`, no
    * update will be performed. Similarly, when the
    * function returns `Some`, the value will be
    * updated to the returned value.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    *
    * Returns the value returned by the specified function.
    */
  def modifyOption[A, B](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => (Option[A], B)
  )(
    implicit codec: Codec[A]
  ): F[B]

  /**
    * Optionally updates the value for the specified
    * key using the provided function and the expiry
    * returned by the function.
    *
    * When the provided function returns `None`, no
    * update will be performed. Similarly, when the
    * function returns `Some`, the value will be
    * updated to the returned value.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    *
    * Returns the value returned by the specified function.
    */
  def modifyOption[A, B](
    key: String
  )(
    f: Option[A] => (Option[(A, Duration)], B)
  )(
    implicit codec: Codec[A]
  ): F[B]

  /**
    * Sets the specified key to the provided value and expiry.
    */
  def set[A](
    key: String,
    value: A,
    expiry: Duration
  )(
    implicit codec: Codec[A]
  ): F[Unit]

  /**
    * Updates the expiry for the specified key.
    *
    * The function might not succeed if the key
    * is unset.
    *
    * Returns `true` if the expiry was updated;
    * `false` otherwise.
    */
  def touch(key: String, expiry: Duration): F[Boolean]

  /**
    * Updates the value for the specified key using
    * the provided function and expiry.
    *
    * The function is using check-and-set, so it
    * might not succeed.
    *
    * Returns `Some` with the value returned by the
    * provided function if the value was updated;
    * `None` otherwise.
    */
  def tryModify[A, B](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => (A, B)
  )(
    implicit codec: Codec[A]
  ): F[Option[B]]

  /**
    * Updates the value for the specified key using
    * the provided function and expiry.
    *
    * The function is using check-and-set, so it
    * might not succeed.
    *
    * Returns `true` if the value was updated;
    * `false` otherwise.
    */
  def tryUpdate[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[Boolean]

  /**
    * Updates the value for the specified key using
    * the provided function and expiry.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    */
  def update[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[Unit]

  /**
    * Optionally updates the value for the specified
    * key using the provided function and expiry.
    *
    * When the provided function returns `None`, no
    * update will be performed. Similarly, when the
    * function returns `Some`, the value will be
    * updated to the returned value.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    */
  def updateOption[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => Option[A]
  )(
    implicit codec: Codec[A]
  ): F[Unit]

  /**
    * Optionally updates the value for the specified
    * key using the provided function and the expiry
    * returned by the function.
    *
    * When the provided function returns `None`, no
    * update will be performed. Similarly, when the
    * function returns `Some`, the value will be
    * updated to the returned value.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    */
  def updateOption[A](
    key: String
  )(
    f: Option[A] => Option[(A, Duration)]
  )(
    implicit codec: Codec[A]
  ): F[Unit]

  /**
    * Updates the value for the specified key
    * using the provided function and expiry,
    * returning the updated value.
    *
    * The function is using check-and-set, so it
    * might be retried several times.
    */
  def updateAndGet[A](
    key: String,
    expiry: Duration
  )(
    f: Option[A] => A
  )(
    implicit codec: Codec[A]
  ): F[A]
}
