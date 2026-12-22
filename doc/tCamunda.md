# tCamunda component suite

Talend components that start Camunda BPMN process instances and turn a Talend job into an **external task worker** of a Camunda process. The components use the REST API of the Camunda 7 engine.

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7 (tested with 7.24), code state December 2026.
> Camunda 8 uses another API (job workers instead of external tasks) and is not supported.

## Contents

1. [Components](#components)
2. [How the components work together](#how-the-components-work-together)
3. [Installation](#installation)
4. [Connection settings](#connection-settings)
5. [Parameter input kinds](#parameter-input-kinds)
6. [Sending variables](#sending-variables)
7. [Reading variables](#reading-variables)
8. [Error handling and retries](#error-handling-and-retries)
9. [JMX monitoring](#jmx-monitoring)
10. [Scenarios](#scenarios)
11. [Test engine](#test-engine)
12. [Known limitations](#known-limitations)

## Components

| Component | Purpose | Manual |
|---|---|---|
| tCamundaStartProcessInstance | Starts a process instance with variables, optionally returns variables. | [tCamundaStartProcessInstance.md](tCamundaStartProcessInstance.md) |
| tCamundaExtTaskFetchAndLock | Fetches and locks external tasks of a topic repeatedly and delivers them as flow. **Root of all worker components.** | [tCamundaExtTaskFetchAndLock.md](tCamundaExtTaskFetchAndLock.md) |
| tCamundaExtTaskComplete | Completes a task (the "OK" answer), optionally with result variables. | [tCamundaExtTaskComplete.md](tCamundaExtTaskComplete.md) |
| tCamundaExtTaskBpmnError | Reports a business error; the process continues at the matching error event. | [tCamundaExtTaskBpmnError.md](tCamundaExtTaskBpmnError.md) |
| tCamundaExtTaskFailure | Reports a technical failure; the task is retried later or gets an incident. | [tCamundaExtTaskFailure.md](tCamundaExtTaskFailure.md) |
| tCamundaExtTaskUpdateVariables | Sets process variables without finishing the task. | [tCamundaExtTaskUpdateVariables.md](tCamundaExtTaskUpdateVariables.md) |
| tCamundaExtTaskUnlock | Gives a task back, so that it can be fetched again at once. | [tCamundaExtTaskUnlock.md](tCamundaExtTaskUnlock.md) |
| tCamundaExtTaskClose | Closes the connection and the JMX registration of a tCamundaExtTaskFetchAndLock. | [tCamundaExtTaskClose.md](tCamundaExtTaskClose.md) |

All components are in the palette under **Camunda**.

## How the components work together

### External tasks in Camunda

A service task with the implementation *External* (`camunda:type="external"`) does not run code in the engine. It puts a task into a **topic** and waits. A worker asks the engine for tasks of this topic (*fetch and lock*), gets the task together with the requested process variables, and **locks** it for a given time. Only this worker can answer the task during the lock. The worker answers with one of:

| Answer | Component | Effect in the process |
|---|---|---|
| complete | tCamundaExtTaskComplete | The task is done, the process continues. Variables can be returned. |
| bpmnError | tCamundaExtTaskBpmnError | A business error: the process continues at the error boundary event with the same error code. |
| failure | tCamundaExtTaskFailure | A technical error: the task is fetched again after a timeout, or gets an incident when no retries are left. |
| unlock | tCamundaExtTaskUnlock | The lock is removed, any worker can fetch the task again. |
| (none) | – | When the lock expires, the task can be fetched again. An answer after the expiration is refused. |

tCamundaExtTaskUpdateVariables sets variables of the process instance and does not answer the task.

### The worker job

- **tCamundaExtTaskFetchAndLock** starts the subjob and keeps fetching until its runtime is over. Every fetched task is one row of its output flow (in bulk mode: one row per fetch).
- The answer components select the tCamundaExtTaskFetchAndLock in **Fetch and Lock component**. They take the worker id, the server, the HTTP connection and the current task id from it. They need no connection settings of their own. If none is selected and the job contains exactly one tCamundaExtTaskFetchAndLock, that one is used; with none or several the job stops with an error that names the component.
- An answer component is placed in the flow of the tasks (it runs once per incoming row) or in a subjob that is triggered per task (for example after a `tFlowToIterate`).
- **tCamundaExtTaskClose** is connected with *OnSubjobOk* to the subjob of tCamundaExtTaskFetchAndLock.

![Worker job with complete, update variables and failure](tCamundaExtTaskFetchAndLock_demo_single_mode.png)

## Installation

- Studio and job runtime need **Java 17** (Talend 8 or [Talaxie](https://talaxie.github.io/)).
- Download the components from the [Releases](https://github.com/jlolling/talendcomp_tCamundaComponents/releases) of the project, or build them with `mvn clean install` (folder `target/components`). Copy all component folders into the user component folder of your Studio.
- **Only tCamundaExtTaskFetchAndLock and tCamundaStartProcessInstance contain the libraries** (Apache HttpClient, Jackson). The answer components and tCamundaExtTaskClose use them through tCamundaExtTaskFetchAndLock, which every worker job contains anyway.
- The components use Jackson 2.13. They can conflict with other components in the same job that bring another Jackson version.

## Connection settings

tCamundaExtTaskFetchAndLock and tCamundaStartProcessInstance have the same settings for the server (group *Camunda*):

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Use alternate end-point | `USE_ALTERNATE_ENDPOINT` | Check box | off | On: the full URL of the REST resource is given in *Alternate end-point*. |
| Alternate end-point | `ALTERNATE_ENDPOINT` | Java code (String) | see the component | Only with *Use alternate end-point*. The complete URL of the resource, for example `"http://host:8080/engine-rest/engine/default/external-task"`. Needed if the REST API is not under `/engine-rest`. |
| Camunda Server base URL | `CAMUNDA_SERVICE` | Java code (String) | `"http://localhost:8080"` | Only without alternate end-point. Protocol, host and port, without path. The components append `/engine-rest/engine/<engine>/...`. |
| Camunda Engine | `CAMUNDA_ENGINE` | Java code (String) | `"default"` | Only without alternate end-point. Name of the process engine; an application server can run several engines. |
| Need authentication | `NEED_AUTHENTICATION` | Check box | off | Sends the credentials with HTTP Basic authentication, already with the first request. The REST API of Camunda has no authentication by default; it must be activated in the engine (Camunda Run: `camunda.bpm.run.auth.enabled: true`). |
| User | `CAMUNDA_USER` | Java code (String) | – | Only with *Need authentication*. |
| Password | `CAMUNDA_PASSWORD` | Password | – | Only with *Need authentication*. |

A wrong password gives HTTP 401 and is not repeated. Camunda locks a user for some seconds after a failed login, the time grows with every further failure, and after 10 failures the user is locked until an administrator unlocks it (`loginMaxAttempts`). Correct the credentials before starting a worker again and again.

Where the REST API is found:

| Installation | Base URL | REST path |
|---|---|---|
| Camunda Run, Spring Boot with `camunda-bpm-spring-boot-starter-rest`, Tomcat or WildFly distribution | `http://host:8080` | `/engine-rest` (the default of the components) |
| Older Camunda Run versions or own REST path | – | use the alternate end-point with the full URL |

## Parameter input kinds

The column *Input* of the tables in the manuals names the kind of field:

| Input | Meaning |
|---|---|
| **Java code** (type) | Text field. The content is put into the generated job code as a Java expression of the given type: text in double quotes (`"myTopic"`), numbers without quotes (`60000`). Context variables, `globalMap` values and method calls are possible (`context.camunda_url`). |
| **Check box** | On or off. |
| **Selection** | One value of a list, or one component of the job. |
| **Table** | One row per column of the schema, or rows added by the user. |
| **Schema** | The columns of the component. |

Check boxes, selections and tables are fixed when the job code is generated; they cannot be set by a context variable.

## Sending variables

tCamundaStartProcessInstance, tCamundaExtTaskComplete and tCamundaExtTaskUpdateVariables send variables. Each column of the schema is one variable. The table *Variables* has these columns:

| Column (UI label) | Description |
|---|---|
| Camunda Var Name | Name of the variable in the process. Empty: the name of the schema column. Use it for names that are no Java identifiers (`order-id`). Java code (String). |
| Value | Java expression for the value, if it does not come from the incoming flow (`context.orderId`, `globalMap.get("x")`). Empty: the variable is not sent. |
| Value type | *Primitive type*: the type follows the type of the column (see below). *JSON formatted value* and *XML formatted value*: the value is a JSON or XML document (String, or `JsonNode` for JSON). |
| Java object type | Only for JSON and XML values: the Java class the engine shall deserialize the document into (for example `com.company.Order`). The class must be on the classpath of the engine. Empty: the variable has the Camunda type `json` or `xml`. |

How values are sent:

| Java type of the value | Camunda type |
|---|---|
| String | `String`; `json` or `xml` with JSON or XML formatted value |
| Integer, Short, Long, Boolean | `Integer`, `Short`, `Long`, `Boolean` |
| Double, Float, BigDecimal | `Double` (BigDecimal loses precision) |
| Date | `Date`, in the format of the REST API `yyyy-MM-dd'T'HH:mm:ss.SSSZ` |
| byte[] | `Bytes` |
| JsonNode | `json`, or `Object` with a Java object type; needs *JSON formatted value* |
| other objects | the text of `toString()`, as `String`, `json` or `xml` |
| null | `Null` |

The types `json` and `xml` need the Camunda Spin plugin in the engine. Camunda Run contains it; in an own Spring Boot application `camunda-engine-plugin-spin` and `camunda-spin-dataformat-all` must be added. Without Spin the engine answers `Unsupported value type 'json'`.

## Reading variables

tCamundaExtTaskFetchAndLock (and tCamundaStartProcessInstance for the returned variables) converts the variables into the type of the schema column:

| Column type | Conversion |
|---|---|
| String | The value as text. JSON values give their JSON text. |
| Integer, Long, Short, Double, Float, BigDecimal | Numbers directly; texts are parsed with a dot as decimal separator (thousands separator comma). |
| Boolean | Booleans directly; texts and numbers: true for `true`, `1`, `yes`, `y`, `ja`, `j`, `oui`, `sí`, `да`, `ok`, `x`, false for `false`, `0`, `no`, `n`, `nein`, `non`, `нет`. Other texts are an error. |
| Date | The text is parsed with the date pattern of the column; if it does not fit, with a list of common patterns. |
| Object | The value is parsed as JSON and delivered as Jackson `JsonNode`. Use it for `json` variables. A plain text that is no JSON is an error. |

Other column types (Character, Byte, byte[], List) are not supported and give a compile error.

**Null and missing values:** a variable that is null, or missing while *Allow missing* is on, gives null. A null value in a column that is not nullable stops the job.

## Error handling and retries

- A request that failed is repeated: *Max retries after failure* (default 5) times, with *Wait ms after error before repeat request* (default 1000) between the attempts. This applies to network errors and to server errors (HTTP 5xx).
- Client errors (HTTP 4xx, for example an unknown process definition key or a task locked by another worker) are not repeated, because the answer would not change. Exceptions are 408 and 429.
- A start of a process instance that ran into the read timeout is not repeated either: the engine may have started the instance already.
- The answer components use the retry settings and the HTTP connection of their tCamundaExtTaskFetchAndLock.
- If the last attempt fails, the component stops the job with the message of the engine. There is no *Die on error* option; use *OnSubjobError*, *OnComponentError* or a `tLogCatcher`. The message is also in the return value `ERROR_MESSAGE`.
- These retries have nothing to do with the retries of a task in Camunda, which tCamundaExtTaskFailure sets.

## JMX monitoring

With *Enable JMX Monitoring* (advanced settings of tCamundaExtTaskFetchAndLock) the worker registers an MBean `de.jlo.talendcomp.camundExtTask:type=CamundaExtTaskInfo,topic=<topic>,workerId=<worker id>`. It can be watched with VisualVM or JConsole while the job runs.

![MBean in VisualVM](tCamundaExtTask_JMX_metrics.png)

| Attributes | Content |
|---|---|
| `FetchAndLocksCount`, `FetchAndLockDuration*`, `FetchAndLockRetries*` | Number, duration (ms) and request retries of the fetch requests |
| `FetchedTasks*` | Number of tasks per fetch |
| `CompletsCount*`, `CompleteDuration*`, `CompleteRetries*` | Complete answers |
| `TaskProcessed*`, `TaskProcessingDuration*` | Time from receiving a task to its answer |
| `BpmnErrorCount*`, `FailureCount*` | BPMN error and failure answers |
| `Topic`, `CamundaExtTaskURL`, `UseLongPolling`, `AsyncResponseTimeout`, `WorkerStartTime`, `LastTaskFetchedTime` | Configuration and state |

Attributes ending with `Period` cover the last measurement period (`MeasurementRefreshTime`, 10 s), the others the whole runtime.

Writable attributes and operations:

| Name | Effect |
|---|---|
| `FetchSize` | Changes *Max tasks to fetch* for the next fetch. |
| `LockDuration` | Changes the lock duration (ms) for the next fetch. |
| `stopFetching()` | Ends the worker after the current fetch: the end time is set to now. |

![Several workers in parallel](tCamundaExtTask_JMX_metrics_parallel.png)

## Scenarios

### Simple worker

[tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md#scenario-simple-worker) fetches tasks, a `tMap` decides per task between complete, update variables and failure.

### Worker that runs a child job per task

In production the work is often done by a child job. Each task is passed with `tFlowToIterate` to a `tRunJob`; depending on its result, tCamundaExtTaskComplete or tCamundaExtTaskFailure answers.

![Worker with child job](tCamundaExtTask_real_live_job_now.png)

Several workers can run in parallel in one JVM, for example started by a controller job with `tLoop` and `tRunJob` (*Iterate* in parallel). Each needs its own worker id.

![Controller job starting workers in parallel](external_tasks_controller.png)

### Limited number of running process instances

[tCamundaStartProcessInstance](tCamundaStartProcessInstance.md#scenario-limited-number-of-running-instances) starts new instances only up to a maximum of running instances.

## Test engine

The project contains a Camunda 7.24 engine as Docker container to try the components, see the [README](../README.md#camunda-engine-for-tests-docker). Its REST API needs Basic authentication with the user `demo` and the password `demo`. It deploys the process `testProcess` with an external task in the topic `testTopic`; a BPMN error with the code `TEST_ERROR` is caught.

## Known limitations

- Dates are sent in the default format of the Camunda REST API (`yyyy-MM-dd'T'HH:mm:ss.SSSZ`). An engine whose REST API was configured with another date format (context parameter `org.camunda.bpm.engine.rest.jackson.dateFormat`) refuses them. Up to version 8.3 the components sent `yyyy-MM-dd'T'HH:mm:ss`.
- Only HTTP Basic authentication is supported.
- Camunda 8 is not supported.
