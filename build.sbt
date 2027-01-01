import scala.xml.transform.{RewriteRule, RuleTransformer}
import scala.xml.{Elem, Node, NodeSeq}

import Dependencies.Versions

lazy val requiredJdk = 25

lazy val binaryCompatibleWith = Set("1.0.0", "1.0.1")

lazy val checkedJdk: Int = {
  val running = sys.props.getOrElse("java.specification.version", "unknown")
  val major   = running.split('.').headOption.flatMap(_.toIntOption).getOrElse(0)

  if (major < requiredJdk) {
    sys.error(
      s"bridge4s requires JDK $requiredJdk or newer; this build is running on JDK $running. " +
        "kyo ships Java 25 class files, so bridge4s-kyo cannot be compiled by an older JDK. " +
        "Point JAVA_HOME at a JDK 25 install (`cs java --jvm 25`, or `brew install openjdk@25`) and retry."
    )
  }

  major
}

Global / onLoad := {
  val _ = checkedJdk
  (Global / onLoad).value
}

lazy val olderJdk: Option[File] = sys.env.get("BRIDGE4S_TEST_JAVA_HOME").map(file)

lazy val testJvmSettings = Seq(
  Test / fork := true,
  Test / javaOptions += "-Xss1m",
) ++ olderJdk.map(home => Test / javaHome := Some(home))

lazy val sourceLevel = settingKey[String]("Scala -source level the build compiles against")

lazy val bytecode = settingKey[Int]("Java version the published classes run on")

lazy val checkVulnerabilities = taskKey[Unit]("ask osv.dev about every dependency the published modules bring in")

lazy val publishedDependencies = Def.task {
  val modules = update.value.configuration(ConfigRef("runtime")).toSeq.flatMap(_.modules).filterNot(_.evicted).map(_.module)
  val own     = organization.value

  if ((publish / skip).value) Nil
  else
    modules
      .filterNot(module => module.organization == own)
      .map(module => Vulnerabilities.Coordinates(s"${module.organization}:${module.name}", module.revision))
}

lazy val withoutTestDependencies = new RuleTransformer(
  new RewriteRule {
    override def transform(node: Node): Seq[Node] =
      node match {
        case dependency: Elem if dependency.label == "dependency" && (dependency \ "scope").text == "test" => NodeSeq.Empty
        case other                                                                                         => other
      }
  }
)

lazy val commonSettings = testJvmSettings ++ Seq(
  organization           := "now.sendline",
  organizationName       := "Sendline",
  organizationHomepage   := Some(uri("https://oss.sendline.now/")),
  homepage               := Some(uri("https://oss.sendline.now/bridge4s/")),
  description            := "One interface for cats-effect, ZIO, Kyo, rapid and ox",
  version                := "1.0.2",
  versionScheme          := Some("early-semver"),
  scalaVersion           := Versions.scala3,
  parallelExecution      := true,
  publishMavenStyle      := true,
  Test / publishArtifact := false,
  licenses               := List(License.Apache2),
  pomIncludeRepository   := { _ => false },
  pomPostProcess         := { pom => withoutTestDependencies(pom) },
  publishTo              := localStaging.value,
  scmInfo                := Some(
    ScmInfo(
      uri("https://github.com/Sendline-now/bridge4s"),
      "git@github.com:Sendline-now/bridge4s.git",
    )
  ),
  developers             := List(
    Developer(
      "shadowsmind",
      "Alexandr Oshlakov",
      "shadowsmind.dev@gmail.com",
      uri("https://github.com/shadowsmind"),
    )
  ),
  exportJars             := false,
  sourceLevel            := "3.9",
  bytecode               := 17,
  scalacOptions ++= Seq(
    "-encoding",
    "UTF-8",
    "-java-output-version",
    bytecode.value.toString,
    s"-source:${sourceLevel.value}",
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Xcheck-macros",
    "-Wunused:all",
    "-Wvalue-discard",
    "-WunstableInlineAccessors",
    "-Wshadow:all",
    "-Winfer-union",
    "-Wimplausible-patterns",
    "-Wrecurse-with-default",
  ),
  scalacOptions ++= (if (sourceLevel.value == "future") Nil else Seq("-Werror", "-Wconf:msg=@nowarn annotation does not suppress any warnings:s")),
  credentials ++= Seq(Path.userHome / ".sbt" / "sonatype_credentials").filter(_.isFile).map(Credentials(_)),
  mimaPreviousArtifacts  := binaryCompatibleWith.map(version => organization.value %% moduleName.value % version),
)

lazy val unpublished = Seq(publish / skip := true, mimaPreviousArtifacts := Set.empty)

def module(id: String, path: String): Project =
  Project(id, file(path)).settings(commonSettings).settings(name := s"bridge4s-$id")

lazy val core = module("core", "core")

lazy val behavior = module("behavior", "behavior")
  .settings(unpublished)
  .settings(libraryDependencies += Dependencies.Testing.scalatest)
  .dependsOn(core)

lazy val cats = module("cats", "runtime/cats")
  .settings(libraryDependencies ++= Seq(Dependencies.Cats.kernel, Dependencies.Cats.effect % Test))
  .dependsOn(core, behavior % Test)

lazy val fs2 = module("fs2", "streams/fs2")
  .settings(libraryDependencies += Dependencies.Cats.fs2)
  .dependsOn(cats, behavior % Test)

lazy val zio = module("zio", "runtime/zio")
  .settings(libraryDependencies += Dependencies.Zio.zio)
  .dependsOn(core, behavior % Test)

lazy val zioStreams = module("zio-streams", "streams/zio")
  .settings(libraryDependencies += Dependencies.Zio.streams)
  .dependsOn(zio, behavior % Test)

lazy val kyo = module("kyo", "runtime/kyo")
  .settings(
    versionScheme         := Some("pvp"),
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies += Dependencies.Kyo.core,
  )
  .dependsOn(core, behavior % Test)

lazy val rapid = module("rapid", "runtime/rapid")
  .settings(libraryDependencies += Dependencies.Rapid.core)
  .dependsOn(core, behavior % Test)

lazy val ox = module("ox", "runtime/ox")
  .settings(bytecode := 21, libraryDependencies += Dependencies.Ox.core)
  .dependsOn(core, behavior % Test)

lazy val examples = module("examples", "examples")
  .settings(unpublished)
  .settings(
    bytecode := 21,
    libraryDependencies ++= Seq(Dependencies.Cats.effect, Dependencies.Testing.scalatest % Test),
  )
  .dependsOn(fs2, zio, ox)

lazy val benchmarks = module("benchmarks", "benchmarks")
  .enablePlugins(JmhPlugin)
  .settings(unpublished)
  .settings(
    bytecode := requiredJdk,
    Jmh / dependencyClasspath += Attributed.blank((Compile / packageBin).value),
    libraryDependencies += Dependencies.Cats.effect,
  )
  .dependsOn(fs2, zioStreams, kyo, rapid, ox)

lazy val root = project
  .in(file("."))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name                 := "bridge4s",
    checkVulnerabilities := Def.uncached {
      val artifacts = publishedDependencies.all(ScopeFilter(inAggregates(ThisProject))).value.flatten.distinct
      val found     = Vulnerabilities.of(artifacts)

      found.foreach { case (artifact, advisories) => streams.value.log.error(s"$artifact: ${advisories.mkString(", ")}") }
      if (found.nonEmpty) sys.error(s"${found.size} of ${artifacts.size} dependencies have known vulnerabilities")
      streams.value.log.info(s"${artifacts.size} dependencies, no known vulnerabilities")
    },
  )
  .aggregate(core, behavior, cats, fs2, zio, zioStreams, kyo, rapid, ox, examples, benchmarks)
