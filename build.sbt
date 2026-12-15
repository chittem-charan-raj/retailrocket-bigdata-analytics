name := "ecommerce-analytics"
version := "1.0"
scalaVersion := "2.12.18"

val sparkVersion = "3.5.1"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"   % sparkVersion,
  "org.apache.spark" %% "spark-sql"    % sparkVersion,
  "org.apache.spark" %% "spark-mllib"  % sparkVersion,
  "org.apache.spark" %% "spark-graphx" % sparkVersion
)
