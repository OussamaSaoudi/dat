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

package io.delta.workload.validate

import java.nio.file.{Files, Path}
import java.util.concurrent.Executors

import scala.collection.mutable
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.commons.io.FileUtils
import org.apache.spark.sql.SparkSession

import io.delta.workload.capture.{CdfCapture, CheckpointCapture, CrcCapture, ReadCapture, SnapshotCapture}
import io.delta.workload.deltaharness.DeltaHarness
import io.delta.workload.engine.{SpecOutcome => EngineOutcome}
import io.delta.workload.json.JsonUtil
import io.delta.workload.model._
import io.delta.workload.write.WriteReplay

/** The outcome of validating a single spec: passed, or failed with a reason. */
sealed trait SpecOutcome { def spec: String }
case class SpecPassed(spec: String) extends SpecOutcome
case class SpecFailed(spec: String, reason: String) extends SpecOutcome

/** Result of validating a workload tree: one [[SpecOutcome]] per spec. */
case class ValidationResult(outcomes: Seq[SpecOutcome]) {
  def failures: Seq[SpecFailed] = outcomes.collect { case f: SpecFailed => f }
  def passed: Int = outcomes.count(_.isInstanceOf[SpecPassed])
  def success: Boolean = failures.isEmpty
  def errors: Seq[String] = failures.map(f => s"${f.spec}: ${f.reason}")
}

/**
 * The single validator for every spec type. Walks a generated workload tree (or one test dir)
 * and validates each captured spec under `specs/`, dispatching on the `type` field:
 *
 *   - `write`: replay its `commits` into a fresh table, compare rows to `expected/<name>/`.
 *   - `read` / `snapshot` / `cdf`: the captured-vs-replayed target is chosen once per directory. If
 *     the directory has a write spec, every such spec validates against the table replayed from it
 *     (a read/cdf by rows only; a snapshot leniently, since a replay mints fresh per-table ids).
 *     Otherwise it is read-only: validate against the captured `delta/` table exactly.
 *   - `checkpoint` / `crc`: assert the sidecar file exists at the spec's version; contents are
 *     covered by a paired snapshot/read spec.
 *
 * Used both as the presubmit acceptance entry point ([[validateAll]]) and by the generator to
 * self-check a freshly generated test dir ([[validateTestDir]]).
 */
object WorkloadValidator {

  /** Check a frozen assertion, or replay a single write and check its siblings on that replay. */
  def validateSpec(spark: SparkSession, specFile: Path): Unit = {
    JsonUtil.readSpec(specFile) match {
      case _: WriteSpec =>
        val assertions = listSpecs(specFile.getParent).filterNot(_ == specFile)
          .map(file => file -> JsonUtil.readSpec(file))
        require(assertions.nonEmpty, s"Write spec has no companion assertions: $specFile")
        withReplay(spark, specFile) { table =>
          checkpointFirst(assertions).foreach { case (file, spec) =>
            validateAssertion(spark, file, spec, table,
              replay = true, checkMetadata = false)
          }
        }
      case assertion =>
        val table = specFile.getParent.getParent.resolve("delta")
        validateAssertion(spark, specFile, assertion, table, replay = false, checkMetadata = false)
    }
  }

  // Companion reads must see the checkpoints even when their filenames sort first.
  private def checkpointFirst(specs: Seq[(Path, Spec)]): Seq[(Path, Spec)] =
    specs.sortBy { case (_, spec) => !spec.isInstanceOf[CheckpointSpec] }

  private def withReplay[T](spark: SparkSession, spec: Path)(check: Path => T): T = {
    val scratch = Files.createTempDirectory("wl_replay")
    val table = scratch.resolve("delta")
    try {
      WriteReplay.replayInto(spark, spec.getParent.getParent, spec, table)
      check(table)
    } finally FileUtils.deleteDirectory(scratch.toFile)
  }

  private def validateAssertion(
      spark: SparkSession, file: Path, spec: Spec, table: Path, replay: Boolean,
      checkMetadata: Boolean): Unit = {
    require(Files.isDirectory(table), s"no captured table at $table")
    def expected = file.getParent.getParent.resolve("expected")
      .resolve(file.getFileName.toString.stripSuffix(".json"))
    spec match {
      case _: ReadSpec => ReadCapture.validateFromSpec(spark, table, expected, file, checkMetadata)
      case _: CdfSpec => CdfCapture.validateFromSpec(spark, table, expected, file)
      case _: SnapshotSpec => SnapshotCapture.validateFromSpec(spark, table, file, replay)
      case action: ActionSpec => SnapshotCapture.validateAction(spark, table, action, replay)
      case checkpoint: CheckpointSpec =>
        if (replay) DeltaHarness.get.openLog(spark, table.toString).checkpoint(checkpoint.version)
        CheckpointCapture.validateFromSpec(spark, table, file)
      case _: CrcSpec => CrcCapture.validateFromSpec(spark, table, file)
      case _: WriteSpec => throw new IllegalArgumentException(s"Unexpected write assertion: $file")
    }
  }

  def validateAll(spark: SparkSession, workloadRoot: Path): ValidationResult = {
    require(Files.isDirectory(workloadRoot), s"Not a directory: $workloadRoot")
    val testDirs = listChildren(workloadRoot).filter(Files.isDirectory(_))
    // Each directory has independent tables; the harness isolates engine-specific SQL settings.
    val pool = Executors.newFixedThreadPool(
      math.min(8, math.max(1, Runtime.getRuntime.availableProcessors)))
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutorService(pool)
    val results =
      try Await.result(Future.sequence(testDirs.map(d => Future {
        DeltaHarness.get.withValidationSession(spark, d) {
          session => validateTestDir(session, d)
        }
      })), Duration.Inf)
      finally pool.shutdown()
    ValidationResult(results.flatMap(_.outcomes))
  }

  /**
   * Validate every spec in one test dir. Write-derived read/snapshot specs and the write spec
   * share a single replayed table per write spec (memoized). Returns pass count + error details.
   */
  def validateTestDir(spark: SparkSession, testDir: Path): ValidationResult = {
    val specsDir = testDir.resolve("specs")
    if (!Files.isDirectory(specsDir)) return ValidationResult(Seq.empty)
    val deltaTable = testDir.resolve("delta")

    val outcomes = mutable.ArrayBuffer[SpecOutcome]()
    def id(file: Path): String =
      s"${testDir.getFileName}/${file.getFileName.toString.stripSuffix(".json")}"
    def attempt[T](file: Path)(run: => T): Option[T] = try Some(run) catch {
      case NonFatal(error) =>
        EngineOutcome.rethrowFatal(error)
        outcomes += SpecFailed(id(file), error.toString)
        None
    }
    val parsed = listSpecs(specsDir).flatMap(file => attempt(file)(file -> JsonUtil.readSpec(file)))
    val (writes, assertions) = parsed.partition(_._2.isInstanceOf[WriteSpec])
    def check(table: Path): Unit = checkpointFirst(assertions).foreach { case (file, spec) =>
      attempt(file) {
        validateAssertion(spark, file, spec, table, writes.nonEmpty, checkMetadata = writes.isEmpty)
        outcomes += SpecPassed(id(file))
      }
    }
    if (writes.isEmpty) check(deltaTable)
    else writes.foreach { case (file, _) =>
      attempt(file) {
        require(writes.size == 1, s"Multiple write specs in $specsDir")
        require(assertions.nonEmpty, s"Write spec has no companion assertions: $file")
        withReplay(spark, file)(check)
        outcomes += SpecPassed(id(file))
      }
    }
    ValidationResult(outcomes.toSeq)
  }

  /**
   * Validate the metadata specs under `specsDir` against an already-written table at `tablePath`.
   */
  def validateAgainstTable(spark: SparkSession, tablePath: Path, specsDir: Path): ValidationResult = {
    val outcomes = mutable.ArrayBuffer[SpecOutcome]()
    // A table that fails to open is the most severe engine failure; surface it as a failure rather
    // than swallowing it into a sentinel that makes every spec skip and the result falsely pass.
    val latest =
      try DeltaHarness.get.openLog(spark, tablePath.toString).update().version
      catch {
        case NonFatal(e) =>
          return ValidationResult(Seq(SpecFailed("table", s"failed to open table at $tablePath: $e")))
      }
    listSpecs(specsDir).foreach { specFile =>
      val id = specFile.getFileName.toString.stripSuffix(".json")
      def underWrite(v: Long): SpecOutcome =
        SpecFailed(
          id,
          s"spec version $v > table latest $latest: engine under test never reproduced that " +
            s"version (silent under-write)"
        )
      try {
        JsonUtil.readSpec(specFile) match {
          case s: CheckpointSpec if s.version > latest => outcomes += underWrite(s.version)
          case s: CrcSpec if s.version > latest => outcomes += underWrite(s.version)
          case s: SnapshotSpec if s.query.version.exists(_ > latest) =>
            outcomes += underWrite(s.query.version.get)
          case _: CheckpointSpec =>
            CheckpointCapture.validateFromSpec(spark, tablePath, specFile)
            outcomes += SpecPassed(id)
          case _: CrcSpec =>
            CrcCapture.validateFromSpec(spark, tablePath, specFile)
            outcomes += SpecPassed(id)
          case _: SnapshotSpec =>
            SnapshotCapture.validateFromSpec(spark, tablePath, specFile, isWriteValidation = true)
            outcomes += SpecPassed(id)
          case _ => // read / cdf / write -- rows are validated by the harness's read-back
        }
      } catch { case NonFatal(e) => outcomes += SpecFailed(id, e.toString) }
    }
    ValidationResult(outcomes.toSeq)
  }

  private def listSpecs(specsDir: Path): Seq[Path] = {
    val stream = Files.list(specsDir)
    try stream.iterator().asScala.filter(_.getFileName.toString.endsWith(".json")).toSeq.sorted
    finally stream.close()
  }

  private def listChildren(dir: Path): List[Path] = {
    val stream = Files.list(dir)
    try stream.iterator().asScala.toList finally stream.close()
  }
}
