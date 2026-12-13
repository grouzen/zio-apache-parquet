import sbt._
import sbt.Keys.scalaVersion

object Dep {

  object V {
    val zio           = "2.1.28"
    val zioSchema     = "1.8.7"
    val zioPrelude    = "1.0.0-RC49"
    val zioStreams    = "2.1.28"
    val apacheParquet = "1.18.2"
    val apacheHadoop  = "3.5.0"
    val parquet4s     = "2.23.0"
    val fs2           = "3.12.0"
    val catsEffect    = "3.6.2"
  }

  object O {
    val apacheParquet = "org.apache.parquet"
    val apacheHadoop  = "org.apache.hadoop"
    val zio           = "dev.zio"
    val scalaLang     = "org.scala-lang"
    val parquet4s     = "com.github.mjakubowski84"
    val fs2           = "co.fs2"
    val typelevel     = "org.typelevel"
  }

  lazy val zio                 = O.zio %% "zio"                   % V.zio
  lazy val zioSchema           = O.zio %% "zio-schema"            % V.zioSchema
  lazy val zioSchemaDerivation = O.zio %% "zio-schema-derivation" % V.zioSchema
  lazy val zioPrelude          = O.zio %% "zio-prelude"           % V.zioPrelude
  lazy val zioPreludeMacros    = O.zio %% "zio-prelude-macros"    % V.zioPrelude
  lazy val zioStreams          = O.zio %% "zio-streams"           % V.zioStreams
  lazy val zioTest             = O.zio %% "zio-test"              % V.zio
  lazy val zioTestSbt          = O.zio %% "zio-test-sbt"          % V.zio

  lazy val parquetHadoop = O.apacheParquet % "parquet-hadoop" % V.apacheParquet
  lazy val parquetColumn = O.apacheParquet % "parquet-column" % V.apacheParquet
  lazy val parquetCommon = O.apacheParquet % "parquet-common" % V.apacheParquet

  lazy val hadoopCommon = O.apacheHadoop % "hadoop-common" % V.apacheHadoop
  lazy val hadoopMapred = O.apacheHadoop % "hadoop-mapred" % "0.22.0"
  lazy val scalaReflect = Def.setting("org.scala-lang" % "scala-reflect" % scalaVersion.value % "provided")

  lazy val parquet4sCore  = O.parquet4s %% "parquet4s-core"  % V.parquet4s
  lazy val parquet4sFs2   = O.parquet4s %% "parquet4s-fs2"   % V.parquet4s
  lazy val parquet4sAkka  = O.parquet4s %% "parquet4s-akka"  % V.parquet4s
  lazy val parquet4sPekko = O.parquet4s %% "parquet4s-pekko" % V.parquet4s
  lazy val fs2Core        = O.fs2       %% "fs2-core"        % V.fs2
  lazy val catsEffect     = O.typelevel %% "cats-effect"     % V.catsEffect

  lazy val core = Seq(
    zio,
    zioSchema,
    zioSchemaDerivation,
    zioPrelude,
    parquetColumn,
    zioTest    % Test,
    zioTestSbt % Test
  )

  lazy val hadoop = Seq(
    hadoopCommon,
    hadoopMapred % Runtime,
    zio,
    zioSchema,
    zioPrelude,
    zioPreludeMacros,
    zioStreams,
    parquetHadoop,
    parquetColumn,
    parquetCommon,
    zioTest      % Test,
    zioTestSbt   % Test
  )

  lazy val benchmarks = Seq(
    zio,
    zioSchema,
    zioSchemaDerivation,
    zioStreams,
    parquetHadoop,
    hadoopCommon,
    parquet4sCore
  )

  lazy val benchmarksFs2 = Seq(
    parquet4sFs2,
    fs2Core,
    catsEffect
  )

}
