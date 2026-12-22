# tCamundaExtTaskFetchAndLock

Fetches and locks external tasks of a Camunda topic, again and again, and delivers them as flow. A job with this component is an external task worker; the answers are sent by the other components of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7, code state December 2026.
> The column *Input* of the tables is explained in [Parameter input kinds](tCamunda.md#parameter-input-kinds).

## How it works

1. **Fetch:** the component sends a *fetch and lock* request for the topic. The engine returns up to *Max tasks to fetch* tasks with the requested variables and locks them for this worker for the *Task lock-duration*.
2. **Deliver:** in **single mode** every task is one row of the output flow; the schema columns get the values of the process variables. In **bulk mode** all tasks of one fetch are delivered as one JSON array in one row.
3. **Repeat:** when all tasks of a fetch are delivered, the component waits *Time between fetches* and fetches again. Fetches without tasks deliver no row.
4. **End:** the loop ends when the runtime is over, the stop expression is true, or the JMX operation `stopFetching` was called. Without runtime the job runs until it is killed.

The answer components (complete, BPMN error, failure, unlock, update variables) take the current task from this component. They must run **for the current row**, before the next task is fetched; in single mode this is the case when they are in the same flow or are triggered per row.

The component needs an output flow and has no input flow. It contains the libraries of the suite.

## Basic settings

The server settings (*Use alternate end-point*, *Camunda Server base URL*, *Camunda Engine*, *Need authentication*, *User*, *Password*) are described in [Connection settings](tCamunda.md#connection-settings). Default of *Alternate end-point*: `"http://localhost:8080/engine-rest/engine/default/external-task"`.

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Worker ID | `WORKER_ID` | Java code (String) | `"myWorker"` | Identifies this worker. Tasks are locked for this id; only it can answer them. Workers running at the same time need **different ids**, for example `"worker_" + pid`. |
| Topic name | `TOPIC_NAME` | Java code (String) | `"myTopicName"` | The topic of the external task in the BPMN model (*Topic* in the Camunda Modeler). |
| Use priority (get higher prioritized tasks first) | `USE_PRIORITY` | Check box | off | Fetches tasks with higher priority (*Task priority* in the model) first. |
| Max tasks to fetch | `MAX_TASKS` | Java code (Integer) | `1` | Maximum number of tasks per fetch. |
| Task lock-duration (ms) | `LOCK_DURATION` | Java code (Long) | `60000` | How long the tasks stay locked. The answer must arrive in this time, otherwise the engine refuses it and gives the task to another fetch. |
| Take lock-duration as duration for one task and multiply fetch size with it | `LOCK_DURATION_MULTIPLY_WITH_FETCHSIZE` | Check box | off | The lock duration is *Task lock-duration* × *Max tasks to fetch*. All tasks of a fetch are locked at the same time but processed one after the other, so the last one needs the most time. |
| Runtime in seconds or end date (empty or 0 for endless run) | `STOP_TIME` | Java code (Integer or Date) | – | Seconds after the start, or a `java.util.Date`. Checked before each fetch, so the job can run up to one fetch (with long polling: up to the long polling timeout) longer. Empty or 0: endless. |
| Time between fetches | `SECONDS_BETWEEN_FETCH` | Java code (Integer) | `5` | Pause before each fetch (not before the first), in seconds or milliseconds. Short pauses for many short tasks, long pauses to reduce the load on the engine. |
| Milliseconds (otherwise seconds) | `USE_MILLIS_BETWEEN_FETCH` | Check box | off | Unit of *Time between fetches*. |
| Schema Variables | `SCHEMA` | Schema | – | Single mode: one column per requested variable. Bulk mode: one column of type Object for the task array (and nothing else is filled). |
| Return all currently fetched Tasks at once as json array node | `RETURN_ALL_TASK_CURRENTYL_FETCHED_AT_ONCE` | Check box | off | Switches to bulk mode, see [Bulk mode](#bulk-mode). |
| Column to put in the task array | `TASK_ARRAY_COLUMN` | Selection (column) | – | Only in bulk mode: the column (type Object) that gets the array. |
| Variables | `COLUMN_CONFIG` | Table | – | Only in single mode. One row per schema column, see below. |
| Requested Variables | `VARIABLES_CONFIG` | Table | – | Only in bulk mode. Names of the variables to request (Java code, String), one per row. |
| Convert json String values to plain json values | `DESERIALIZE_JSON_VALUES` | Check box | off | The engine delivers variables of the type `json` as text. On: they are put into the task JSON (`CURRENT_TASK`, task array) as JSON objects instead of text. |

Columns of the table *Variables*:

| Column (UI label) | Description |
|---|---|
| Column | The schema column. Each column is a requested variable. |
| Process Variable Name | Name of the variable in the process, if it differs from the column name. Java code (String). |
| Allow missing | On: a variable that does not exist in the process gives null. Off: the job stops with `The variable: ... is missing`. |

At least one variable must be requested; without one the job stops with `No topic variables available, at least one is mandatory!`. The conversion into the column types is described in [Reading variables](tCamunda.md#reading-variables).

## Advanced settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Enable JMX Monitoring | `ENABLE_JMX` | Check box | off | Registers an MBean with metrics and operations, see [JMX monitoring](tCamunda.md#jmx-monitoring). |
| Reuse http client for all requests | `REUSE_HTTP_CLIENT` | Check box | on | On: one HTTP connection is used for all requests of the worker and its answer components. Off: a new connection for each fetch, for example if a load balancer or proxy closes long-lived connections. |
| Timeout for requests (ms) | `TIMEOUT` | Java code (Integer) | `10000` | Timeout to connect to the engine. Without long polling also the read timeout of all requests. |
| Use long polling feature for fetchAndLock | `USE_LONG_POLLING` | Check box | on | The engine keeps a fetch open until a task arrives or the long polling timeout is over. Tasks are delivered at once, and empty fetches are rare. |
| Long polling timeout | `LONG_POLLING_TIMEOUT` | Java code (Integer) | `60000` | Only with long polling: maximum time (ms) the engine keeps a fetch open. It is also the read timeout of all requests of the worker. Camunda allows up to 1800000 (30 min). |
| Max retries after failure | `MAX_RETRIES_AFTER_ERROR` | Java code (Integer) | `5` | See [Error handling and retries](tCamunda.md#error-handling-and-retries). Also used by the answer components. |
| Wait ms after error before repeat request | `WAIT_TIME_AFTER_ERROR` | Java code (Long) | `1000` | Pause before a retry. |
| Bool expression to stop fetching | `STOP_EXPRESSION` | Java code (boolean) | – | Evaluated before each fetch; `true` ends the loop. For example `globalMap.get("stop") != null` or `new java.io.File("/tmp/stop_worker").exists()`. |

## Single mode

Every task is one row. The schema columns contain the variables, and the return values describe the current task. `CURRENT_TASK` holds the task with its attributes and the requested variables as JSON:

```json
{
  "taskId": "1f064dee-b9c6-11e8-ae8e-acde48001122",
  "id": "1f064dee-b9c6-11e8-ae8e-acde48001122",
  "processInstanceId": "1f0626ce-b9c6-11e8-ae8e-acde48001122",
  "lockExpirationTime": "2018-09-16T17:37:01.113+0200",
  "activityId": "ServiceTask_Logger",
  "activityInstanceId": "ServiceTask_Logger:1f064ded-b9c6-11e8-ae8e-acde48001122",
  "errorMessage": null,
  "errorDetails": null,
  "executionId": "1f064dec-b9c6-11e8-ae8e-acde48001122",
  "processDefinitionId": "externalTaskCamunda:1:c0238ac8-7f61-11e8-a0c2-acde48001122",
  "processDefinitionKey": "externalTaskCamunda",
  "tenantId": null,
  "retries": null,
  "suspended": false,
  "workerId": "worker-1",
  "priority": 0,
  "topicName": "testTopic",
  "productId": 112,
  "schema": "navi",
  "update": {
    "testvar": 112
  }
}
```

The last three attributes are the requested variables `productId`, `schema` and `update`. `update` is a `json` variable shown with *Convert json String values to plain json values*; without the option it would be a text. `retries` and `errorMessage` are set if the task failed before, see [tCamundaExtTaskFailure](tCamundaExtTaskFailure.md#retries).

Read single attributes with Jackson, for example `((com.fasterxml.jackson.databind.JsonNode) globalMap.get("tCamundaExtTaskFetchAndLock_1_CURRENT_TASK")).path("activityId").asText()`.

## Bulk mode

With *Return all currently fetched Tasks at once as json array node* the component delivers one row per fetch. The column chosen in *Column to put in the task array* contains a JSON array with one object per task, built like `CURRENT_TASK` above. This allows processing all tasks of a fetch together, for example with one database query.

- Every task still needs its own answer. The answer components cannot take the task id from this component in bulk mode: use their option *Provide task-id separately* and pass the `id` of each task (for example after a `tJSONDocInput` or `tExtractJSONFields` on the array).
- tCamundaExtTaskComplete also needs the lock expiration time of each task in this mode, or its lock check must be switched off.
- `CURRENT_TASK`, `CURRENT_TASK_ID` and `CURRENT_PROCESS_ID` are not set.

## Return values

| Name | Type | Available | Description |
|---|---|---|---|
| `NB_LINE` | Integer | flow | Number of rows delivered so far |
| `CURRENT_TASK` | Object (`JsonNode`) | flow | Single mode: the current task as JSON, see above |
| `CURRENT_TASK_ID` | String | flow | Single mode: id of the current task |
| `CURRENT_PROCESS_ID` | String | flow | Single mode: id of the process instance of the current task |
| `CURRENT_FETCHED_TASKS_AS_ARRAY_NODE` | Object (`ArrayNode`) | flow | Bulk mode: all tasks of the current fetch |
| `NB_TASKS_CURRENTLY_FETCHED` | Integer | flow | Number of tasks of the current fetch |
| `IS_LAST_TASKS_CURRENTLY_FETCHED` | Boolean | flow | Single mode: the current task is the last of its fetch |
| `NB_FETCH_REQUESTS` | Long | after | Number of fetch requests |
| `NB_FETCH_REQUESTS_WITH_TASKS` | Integer | after | Number of fetch requests that returned tasks |
| `NB_TASKS_TOTAL` | Integer | after | Number of tasks received in total |
| `ERROR_MESSAGE` | String | after | Message of the error that stopped the component |

The values of the schema columns are also in `globalMap` under `<component name>.<column name>`, for example `globalMap.get("tCamundaExtTaskFetchAndLock_1.productId")`.

## Scenario: simple worker

The worker fetches tasks of the topic `testTopic` of the [test engine](tCamunda.md#test-engine) with the variable `productId` (Long), logs them and answers each task.

1. Place a `tCamundaExtTaskFetchAndLock`. Base URL `"http://localhost:8080"`, *Need authentication* with `"demo"` and `"demo"`, *Worker ID* `"worker-1"`, *Topic name* `"testTopic"`, *Runtime* `60`.
2. Schema: `productId` (Long).
3. Connect a `tMap` and a `tLogRow`. The `tMap` has one output per answer, with filters that decide about the answer: complete, update variables or failure.
4. Connect the outputs to tCamundaExtTaskComplete, tCamundaExtTaskUpdateVariables and tCamundaExtTaskFailure. Select `tCamundaExtTaskFetchAndLock_1` in their *Fetch and Lock component*, or leave it empty: with only one tCamundaExtTaskFetchAndLock in the job it is taken automatically.
5. Connect a tCamundaExtTaskClose with *OnSubjobOk*.
6. Start some instances ([README](../README.md#camunda-engine-for-tests-docker)) and run the job.

![Worker job](tCamundaExtTaskFetchAndLock_demo_single_mode.png)

The basic settings (an older version without the alternate end-point and the long polling settings):

![Basic settings](tCamundaExtTaskFetchAndLock_demo_basic_settings_single_mode.png)

## Troubleshooting

| Message or effect | Cause and solution |
|---|---|
| `No topic variables available, at least one is mandatory!` | No variable requested: add a schema column (single mode) or a row in *Requested Variables* (bulk mode). |
| `The variable: ... is missing` | The process has no variable with this name. Check the name (upper and lower case) or switch on *Allow missing*. |
| `The variable: ... is null` | The variable is null but the column is not nullable. |
| `Parse variable: ... as JSON failed` | An Object column gets a variable that is no JSON. Use a String column. |
| `Got status-code: 404` | Wrong base URL, engine name or alternate end-point. |
| `Got status-code: 401` | Authentication needed or wrong credentials. Also a user locked after failed logins, see [Connection settings](tCamunda.md#connection-settings). |
| No rows although tasks exist | Wrong topic name, the tasks are locked by another worker, or the process instances are suspended. |
| Tasks are delivered several times | The lock expired before the answer: raise the lock duration, use *multiply fetch size*, or lower *Max tasks to fetch*. |
