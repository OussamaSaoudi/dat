/*
 * Copyright (2025) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.workload.engine

import scala.util.control.NonFatal

import org.apache.spark.SparkThrowable

import io.delta.workload.deltaharness.DeltaHarness
import io.delta.workload.model._

// =============================================================================
// Spec outcome machinery
//
// The success/failure outcome concern shared by read and snapshot capture/validation: run a capture
// body to a [[SpecExpectation]], assert a declared [[ErrorExpectation]], compare a captured
// expectation against a re-run, and derive/normalize engine error codes.
// =============================================================================

object SpecOutcome {

  /** Only engine execution can satisfy an expected failure, never the golden comparison. */
  def compareExpectation[R](expected: SpecExpectation[R], specName: String)(
      runError: => Option[String])(compare: R => Unit): Unit = expected match {
    case Failed(exp) =>
      val result = try Right(runError) catch {
        case NonFatal(error) => rethrowFatal(error); Left(error)
      }
      val matches = result match {
        case Right(code) => code.exists(value => canonical(value) == canonical(exp.errorCode))
        case Left(error) => matchesFailure(exp, error)
      }
      require(matches, s"$specName: expected error $exp, got ${result.fold(_.toString,
        _.getOrElse("success"))}")
    case Succeeded(exp) => compare(exp)
  }

  private def canonical(code: String): String =
    if (code == "DELTA_MISSING_TRANSACTION_LOG") "DELTA_TABLE_NOT_FOUND" else code

  private def matchesFailure(expected: SpecError, thrown: Throwable): Boolean = {
    val chain = Iterator.iterate(thrown)(_.getCause).takeWhile(_ != null).toVector
    val code = canonical(expected.errorCode)
    val message = Option(expected.errorMessage).getOrElse("")
    val identified = chain.exists { error =>
      val condition = canonical(extractErrorCode(error))
      condition == code || condition.startsWith(code + ".") || error.getClass.getSimpleName == code ||
        (code == "IllegalStateException" && condition == "DELTA_LOG_FILE_NOT_FOUND" &&
          message == "Could not find any delta files for version " +
            error.asInstanceOf[SparkThrowable].getMessageParameters.get("checkpointVersion"))
    }
    def sameCause = message.split("\nCaused by: ", 2).lift(1).contains(chain.last.toString)
    code match {
      case "FAILED_READ_FILE" | "FAILED_READ_FILE.NO_HINT" =>
        identified && (sameCause || DeltaHarness.get.matchesLegacyError(expected, chain.last))
      case "SparkException" if identified =>
        val first = message.takeWhile(_ != '\n')
        first.nonEmpty && chain.exists { cause =>
          Option(cause.getMessage).exists(_.takeWhile(_ != '\n') == first) ||
            first.endsWith(cause.toString.takeWhile(_ != '\n'))
        } && (!message.contains("\nCaused by: ") || sameCause)
      case _ => identified || DeltaHarness.get.matchesLegacyError(expected, chain.last)
    }
  }

  /**
   * Run a capture body to its [[SpecExpectation]]. The body returns the outcome directly (so a
   * capture can record a domain failure such as table-not-found); a non-fatal exception thrown
   * while capturing is recorded as a [[Failed]] with its extracted code. Truly-fatal throwables
   * (OOM, stack overflow, linkage/control-flow) propagate rather than masquerade as a Failed spec.
   */
  def captureExpectation[R](body: => SpecExpectation[R]): SpecExpectation[R] =
    try body
    catch {
      case NonFatal(e) =>
        rethrowFatal(e)
        val cause = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toVector.last
        // Generic Spark file-read wrappers omit the cause from their own message.
        val message = Option(e.getMessage).getOrElse("") +
          (if (cause ne e) s"\nCaused by: $cause" else "")
        Failed(SpecError(extractErrorCode(e), message))
    }

  /**
   * Assert the declared [[ErrorExpectation]] against a captured `expectation`. `onMismatch` runs
   * before the failure is thrown (capture uses it to delete a half-written expected_data dir).
   */
  def assertExpectation[R](expectation: SpecExpectation[R], specName: String,
      expectError: ErrorExpectation)(onMismatch: => Unit = ()): Unit = {
    def fail(msg: String): Nothing = { onMismatch; throw new RuntimeException(s"$specName: $msg") }
    expectError match {
      case AutoDetect => // record whatever happened
      case AnyError => expectation match {
        case Succeeded(_) => fail("declared expectError=(any) but operation succeeded")
        case Failed(_) => // matches
      }
      case ErrorCode(code) => expectation match {
        case Succeeded(_) => fail(s"declared expectError='$code' but operation succeeded")
        case Failed(err) if normalizeErrorCode(err.errorCode) != normalizeErrorCode(code) =>
          fail(s"declared expectError='$code' but got '${err.errorCode}'")
        case Failed(_) => // matches
      }
    }
  }

  /** Re-run an operation purely to capture its error code (None = it succeeded). Non-fatal only. */
  def runErrorCode(body: => Option[String]): Option[String] =
    try body catch {
      case NonFatal(e) =>
        rethrowFatal(e)
        Some(extractErrorCode(e))
    }

  private[workload] def rethrowFatal(error: Throwable): Unit =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null)
      .find(cause => cause.isInstanceOf[Error] || !NonFatal(cause)).foreach(throw _)

  def extractErrorCode(e: Throwable): String = e match {
    case st: org.apache.spark.SparkThrowable =>
      Option(st.getErrorClass).getOrElse(e.getClass.getSimpleName)
    case _ => e.getClass.getSimpleName
  }

  def normalizeErrorCode(code: String): String = code match {
    case "DeltaIllegalStateException" => "DELTA_STATE_RECOVER_ERROR"
    // Version not found errors
    case "IllegalStateException" | "DELTA_LOG_FILE_NOT_FOUND" => "DELTA_VERSION_NOT_FOUND"
    // Timestamp invalid errors
    case "IllegalArgumentException" => "DELTA_TIMESTAMP_INVALID"
    case other => other
  }
}
