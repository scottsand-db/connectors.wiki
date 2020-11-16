# Welcome to Delta Lake Connectors

[toc]

## Introduction

This is the repository for Delta Lake Connectors. It includes the Delta Standalone Reader (DSR) library for querying Delta Lake metadata, as well as a connector to Apache Hive. Future connectors to other popular big-data engines will go here, too. Please refer to the main [Delta Lake](https://github.com/delta-io/delta) repository if you want to learn more about the Delta Lake project.

## Delta Standalone Reader

The DSR is a JVM library to read Delta Lake tables. Unlike https://github.com/delta-io/delta, this project doesn't use Spark to read tables and it has only a few transitive dependencies. It can be used by any application that cannot use a Spark cluster.

### Installation 

You can add the Delta Standalone Reader library as a dependency using your favorite build tool. In any case, please note that the DSR expects packages `hadoop-client` and `parquet-hadoop` to be provided.

#### Maven

Scala 2.12:

```xml
<dependency>
  <groupId>io.delta</groupId>
  <artifactId>delta-standalone_2.12</artifactId>
  <version>0.2.0</version>
</dependency>
```

Scala 2.11:

```xml
<dependency>
  <groupId>io.delta</groupId>
  <artifactId>delta-standalone_2.11</artifactId>
  <version>0.2.0</version>
</dependency>
```

#### SBT

```
libraryDependencies += "io.delta" %% "delta-standalone" % "0.2.0"
```

### API Reference
The DSR provides a number of classes and entities with which to interact and use to query your metadata. A few of them are highlighted here, and only some of their key interfaces are discussed. For more details, please see the official API docs at TODO 

#### DeltaLog
Main class for programmatically interacting with metadata in a read-only manner
- to create a `DeltaLog`, use the `DeltaLog.forTable` method, passing in the `dataPath` of the root location of table data.
- to get the current snapshot of the log, use the `snapshot` method
- to get the latest snapshot with any new data files added to the log, use the `update` method
- to get a snapshot at some historical state of the log, use the `getSnapshotForTimestampAsOf` or `getSnapshotForVersionAsOf` methods

#### Snapshot
An immutable snapshot of the state of the log at some delta version.
- to get a list of the metadata files stored in this snapshot, use the `getAllFiles` method
- to read the actual data that the metadata files reference, use the `open` method. It returns an iterator over the rows of data located in the DeltaLog's `dataPath`

#### 

### Usage
