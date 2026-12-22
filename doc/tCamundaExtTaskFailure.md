# tCamundaExtTaskFailure

Answers an external task with a **failure**: a technical problem, for example a database that is not reachable. The engine offers the task again after a timeout, or creates an incident when no retries are left. Part of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7, code state December 2026.
> The column *Input* of the tables is explained in [Parameter input kinds](tCamunda.md#parameter-input-kinds).

## How it works

- The component answers the **current task** of the selected [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md), or the task whose id is given in *Task-ID*.
- It runs once per incoming row, or once per iteration if it has no input flow.
- The answer contains the **remaining retries**. With retries above 0 the task can be fetched again after *retryTimeout*. With 0 the engine creates an **incident**: the task is not fetched any more until somebody sets new retries in Cockpit or by REST.
- For business problems that the process handles itself, use [tCamundaExtTaskBpmnError](tCamundaExtTaskBpmnError.md).

The component needs no libraries of its own (setting `noJars`); the job must contain the tCamundaExtTaskFetchAndLock.

## Basic settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Fetch and Lock component | `FETCH_AND_LOCK_COMPONENT` | Selection (component) | – | The tCamundaExtTaskFetchAndLock whose task is answered. Empty: the only tCamundaExtTaskFetchAndLock of the job. |
| Schema Failure Response Variables | `SCHEMA` | Schema (fixed) | – | See the table below. |
| Use values from incoming flow | `TAKE_VALUE_FROM_FLOW` | Check box | on | On: the values come from the columns of the incoming row. Off: from the table *Variables*. |
| Variables | `VARIABLES` | Table | – | Only without values from the flow: one Java expression per schema column in *Value*; empty means null. |
| Provide Task-ID separately | `TAKE_TASK_ID_FROM_DATA` | Check box | off | On: the task is given by *Task-ID* instead of the current task. Needed in bulk mode. |
| Task-ID | `TASK_ID` | Java code (String) | – | Only with the option above: the id of the task. |

The schema is fixed:

| Column | Type | Description |
|---|---|---|
| `errorMessage` | String, not nullable | Short reason of the failure. Shown in Cockpit and in the incident, and delivered in `errorMessage` of the task when it is fetched again. |
| `errorDetails` | String | Long description, for example the stack trace. Available in Cockpit and by REST (`/external-task/{id}/errorDetails`). |
| `retries` | Integer | Remaining retries. Null or 0 creates an incident. |
| `retryTimeout` | Long | Milliseconds until the task can be fetched again. Null or 0: at once. |

## Retries

The engine does not count the retries itself: the worker sends the number of retries that are **left**. The task carries the last value in `retries`; it is null as long as the task has never failed. A common rule with three attempts:

```java
// in a tMap, with the current task of tCamundaExtTaskFetchAndLock_1
Integer r = ((com.fasterxml.jackson.databind.JsonNode) globalMap.get("tCamundaExtTaskFetchAndLock_1_CURRENT_TASK")).path("retries").isNumber()
    ? ((com.fasterxml.jackson.databind.JsonNode) globalMap.get("tCamundaExtTaskFetchAndLock_1_CURRENT_TASK")).path("retries").asInt() - 1
    : 2
```

So the first failure sends 2, the second 1 and the third 0, which creates an incident. A growing `retryTimeout` (for example `60000L * (3 - retries)`) gives a temporary problem time to disappear.

## Settings without incoming flow

In a subjob that runs per task (for example after a failed child job), the values come from the table:

![Failure settings with values in the table](tCamundaExtTaskFailure_basic_settings.png)

The *Value* expressions are used in the order of the schema: errorMessage, errorDetails, retries, retryTimeout. With retries `0` as in the picture, every failure creates an incident at once.

## Return values

| Name | Type | Available | Description |
|---|---|---|---|
| `NB_LINE` | Integer | after | Number of failures sent |
| `ERROR_MESSAGE` | String | after | Message of the error that stopped the component |

## Troubleshooting

| Message or effect | Cause and solution |
|---|---|
| The task is not fetched any more | Retries 0 or null: there is an incident. Solve the cause, then set retries in Cockpit (*Increment number of retries*). |
| The task fails again and again without end | The worker always sends the same retries. Decrease them, see [Retries](#retries). |
| `External task with id ... does not exist` | The task was answered already, or the id is wrong. |
| `... It is locked by worker '...'` | The lock expired and another worker has the task. |
