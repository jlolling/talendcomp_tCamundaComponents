# tCamundaStartProcessInstance

Starts a Camunda BPMN process instance with process variables and a business key. Optionally the variables of the new instance are returned as output flow. Part of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.5 (`pom.xml`), Camunda 7, code state December 2026.
> The column *Input* of the tables is explained in [Parameter input kinds](tCamunda.md#parameter-input-kinds).

## How it works

- Every run of the component starts **one** process instance: once per subjob, or once per iteration if it is triggered by *Iterate* (for example after a `tFlowToIterate`). It has no input flow; the values come from Java expressions (context variables, `globalMap`).
- The process is chosen by its **process definition key** (the *Id* of the process in the Camunda Modeler). The latest deployed version is started.
- The request returns when the instance reaches its first **wait state**: an external task, a user task, a timer, a message event, an asynchronous continuation, or the end. Everything before runs inside the request. Design the process so that it reaches a wait state early, otherwise the start can run into the timeout.
- With an output flow the component delivers one row per started instance. With *Return variables in response* its columns contain the values of the variables at the first wait state.

The component contains the libraries of the suite and does not need a tCamundaExtTaskFetchAndLock.

## Basic settings

The server settings (*Use alternate end-point*, *Camunda Server base URL*, *Camunda Engine*, *Need authentication*, *User*, *Password*) are described in [Connection settings](tCamunda.md#connection-settings). The *Alternate end-point* ends with the path up to the key: `"http://localhost:8080/engine-rest/engine/default/process-definition/key/"`; the component appends `<key>/start`.

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Process definition Key | `PROCESS_DEFINITION_KEY` | Java code (String) | – | The key of the process, for example `"testProcess"`. Must not be empty. |
| Business key | `BUSINESS_KEY` | Java code (String) | – | Optional. A key of the business object the instance belongs to, for example an order number. It can be searched in Cockpit and by REST. It is not unique: several instances can have the same business key. Empty or null: no business key. |
| Schema Variables | `SCHEMA` | Schema | – | One column per variable to send or to return. |
| Variables | `VARIABLES` | Table | – | One row per schema column, see below. |
| Return variables in response (provided as output flow) | `VARIABLES_IN_RETURN` | Check box | off | The engine returns all variables of the instance. The columns of the output flow get the values of the variables with the same name. Off: the columns stay null. |

Columns of the table *Variables*:

| Column (UI label) | Description |
|---|---|
| Camunda Var Name | Name of the process variable; empty: the column name. |
| Value | Java expression for the value, for example `context.orderId` or `((Long) globalMap.get("row1.id"))`. Empty: the variable is not sent. |
| Value type | *Primitive type*, *JSON formatted value* or *XML formatted value*, see [Sending variables](tCamunda.md#sending-variables). |
| Java object type | Java class for JSON and XML values. |
| Only in Response | The column is not sent, it only receives a returned variable (for example one that the process sets itself). |

A null value for a column that is not nullable stops the job with `Variable ... cannot be null`. The returned values are converted as described in [Reading variables](tCamunda.md#reading-variables).

## Advanced settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Timeout for requests (ms) | `TIMEOUT` | Java code (Integer) | `10000` | Timeout to connect to the engine and to wait for its answer. The answer comes when the instance reaches its first wait state. |
| Max retries after failure | `MAX_RETRIES_AFTER_ERROR` | Java code (Integer) | `5` | See [Error handling and retries](tCamunda.md#error-handling-and-retries). |
| Wait ms after error before repeat request | `WAIT_TIME_AFTER_ERROR` | Java code (Long) | `1000` | Pause before a retry. |

A start that runs into the timeout is **not** repeated, because the engine may have started the instance already; the job stops with `Read timed out`. Check in Cockpit whether the instance exists before starting it again.

## Return values

| Name | Type | Available | Description |
|---|---|---|---|
| `NB_LINE` | Integer | flow | Number of started instances |
| `PROCESS_DEFINITION_KEY` | String | flow | The key used |
| `PROCESS_INSTANCE_ID` | String | flow | Id of the new instance |
| `BUSINESS_KEY` | String | flow | The business key of the new instance, null without business key |
| `PROCESS_INSTANCE_ENDED` | Boolean | flow | The instance has already ended (it had no wait state) |
| `PROCESS_INSTANCE_SUSPENDED` | Boolean | flow | The instance is suspended |
| `ERROR_MESSAGE` | String | after | Message of the error that stopped the component |

The returned variables are also in `globalMap` under `<component name>.<column name>`.

## Scenario: start instances for the test engine

1. Place a `tFixedFlowInput` with a column `productId` (Long) and some rows, and a `tFlowToIterate`.
2. Connect a tCamundaStartProcessInstance with *Iterate*. Base URL `"http://localhost:8080"`, *Need authentication* with `"demo"` and `"demo"`, *Process definition Key* `"testProcess"`, *Business key* `"product-" + globalMap.get("row1.productId")`.
3. Schema `productId` (Long), *Value* `((Long) globalMap.get("row1.productId"))`.
4. Run the job: one instance per row is waiting at the external task in the topic `testTopic`. A worker with [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md) can process them.

## Scenario: limited number of running instances

The job keeps at most a given number of instances running, as long as there is input data. Every 10 seconds it asks the REST API (`tRESTClient`, `GET /engine-rest/process-instance/count?processDefinitionKey=...`) how many instances run, reads the input data for the difference to the maximum, and starts one instance per record.

![Job design](tCamundaStartProcessInstance_jobdesign_real_live.png)

The settings of the start component. The variables come from the current record (`globalMap` of the `tFlowToIterate`) and from context variables:

![Settings](tCamundaStartProcessInstance_jobdesign_real_live_basic_settings.png)

The picture shows an older installation whose REST API used the path `/rest`, therefore the alternate end-point.

## Troubleshooting

| Message | Cause and solution |
|---|---|
| `No matching process definition with key: ...` | The key is wrong (it is the *Id* of the process, not its name), or the process is not deployed on this engine or tenant. |
| `Got status-code: 404` | Wrong base URL, engine name or alternate end-point. |
| `Got status-code: 401` | Authentication needed or wrong credentials, or the user is locked after failed logins, see [Connection settings](tCamunda.md#connection-settings). |
| `Cannot convert value ... of type 'date'` | The REST API of the engine uses another date format, see [Known limitations](tCamunda.md#known-limitations). |
| `Unsupported value type 'json'` | The engine has no Spin plugin, see [Sending variables](tCamunda.md#sending-variables). |
| `Read timed out` | The process runs too long before its first wait state. Raise *Timeout for requests*, or add an asynchronous continuation (*Asynchronous before*) to the start event. The instance may exist already. |
| Columns of the output flow are null | *Return variables in response* is off, or the variable does not exist at the first wait state. |
