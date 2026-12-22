# tCamundaExtTaskComplete

Completes an external task: the "OK" answer of the worker. The process continues after the task; result variables can be sent with the answer. Part of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7, code state December 2026.
> The column *Input* of the tables is explained in [Parameter input kinds](tCamunda.md#parameter-input-kinds).

## How it works

- The component answers the **current task** of the selected [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md), or the task whose id is given in *Task-ID*.
- It runs once per incoming row, or once per iteration if it has no input flow. Every run completes one task.
- Before sending, it checks whether the lock of the task has expired (*Check lock expiration time*). The engine refuses answers after the expiration if another worker has fetched the task in the meantime; the check gives a clear message and allows to skip such tasks.
- The variables of the schema are set as process variables. Existing variables with the same name are overwritten.
- Worker id, server, credentials and retry settings come from the tCamundaExtTaskFetchAndLock.

The component needs no libraries of its own (setting `noJars`); the job must contain the tCamundaExtTaskFetchAndLock.

## Basic settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Fetch and Lock component | `FETCH_AND_LOCK_COMPONENT` | Selection (component) | – | The tCamundaExtTaskFetchAndLock whose task is answered. Empty: the only tCamundaExtTaskFetchAndLock of the job. |
| Schema Complete Response Variables | `SCHEMA` | Schema | – | One column per variable to send. Can be empty: the task is completed without variables. |
| Use values from incoming flow | `TAKE_VALUE_FROM_FLOW` | Check box | on | On: the values come from the columns of the incoming row with the same name. Off: from the *Value* column of the table *Variables*. |
| Variables | `VARIABLES` | Table | – | One row per schema column, see below. |
| Provide task-id and task expiration time separately | `TAKE_TASK_ID_FROM_DATA` | Check box | off | On: the task is given by *Task-ID* instead of the current task of the tCamundaExtTaskFetchAndLock. Needed in bulk mode. |
| Task-ID | `TASK_ID` | Java code (String) | – | Only with the option above: id of the task, for example `row2.taskId`. Must not be empty. |
| Check lock expiration time | `CHECK_LOCK_EXPIRATION` | Check box | on | Checks before sending whether the lock has expired. |
| Suppress expired task (Otherwise die) | `SUPPRESS_EXPIRED_TASK` | Check box | off | Only with the check: an expired task is not completed, a message goes to the error output, and the job continues. Off: the job stops with `Task id: ... has been expired`. |
| Expiration time (Date type) | `TASK_EXPIRATION_TIME` | Java code (Date) | – | Only with *Provide task-id separately* and the check: the lock expiration time of the task. Must not be null. |

Columns of the table *Variables* (described in detail in [Sending variables](tCamunda.md#sending-variables)):

| Column (UI label) | Description |
|---|---|
| Use | Off: the column is not sent. |
| Camunda Var Name | Name of the process variable; empty: the column name. |
| Value | Only without *Use values from incoming flow*: Java expression for the value; empty: not sent. |
| Value type | *Primitive type*, *JSON formatted value* or *XML formatted value*. |
| Java object type | Java class for JSON and XML values. |

A null value in a column that is not nullable stops the job with `Variable ... cannot be null`.

### Expired tasks

With *Suppress expired task* an expired task is skipped: the component sends nothing, writes a message to the error output and sets `CURRENT_TASK_IS_EXPIRED` to true. The engine offers the task again; another fetch (of this or another worker) will process it once more. The variables of the skipped row are discarded.

The lock expiration time is compared with the time zone offset sent by the engine, so engine and job can run in different time zones. The clocks of both machines must be synchronized.

## Return values

| Name | Type | Available | Description |
|---|---|---|---|
| `NB_LINE` | Integer | after | Number of completed tasks |
| `CURRENT_TASK_IS_EXPIRED` | Boolean | after | The lock of the last task had expired |
| `ERROR_MESSAGE` | String | after | Message of the error that stopped the component |

## Scenario

The worker of a real project gets its result from a child job and returns it as variable `conflicts`. The answer runs in an own subjob, so the value comes from a context variable instead of a flow:

![Settings with values from a context variable](tCamundaExtTaskComplete_basic_settings.png)

- *Use values from incoming flow* is off, *Value* is `context.responseBody`.
- *Suppress expired task* is on, so a slow task does not stop the worker.

See [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md#scenario-simple-worker) for a complete worker.

## Troubleshooting

| Message | Cause and solution |
|---|---|
| `Task id: ... has been expired, Stop fetching.` | The processing took longer than the lock duration. Raise *Task lock-duration* in tCamundaExtTaskFetchAndLock or switch on *Suppress expired task*. If it happens for every task, the clocks of engine and job machine differ. |
| `... cannot be completed by worker '...'. It is locked by worker '...'.` | The lock expired and another worker has fetched the task. |
| `External task with id ... does not exist` | The task was answered already, or the id is wrong. |
| `Fetch and Lock is configured to return all fetched tasks at once as array ...` | Bulk mode: switch on *Provide task-id and task expiration time separately*. |
| `Cannot convert value ... of type 'date'` | The REST API of the engine uses another date format, see [Known limitations](tCamunda.md#known-limitations). |
| `Unsupported value type 'json'` | The engine has no Spin plugin, see [Sending variables](tCamunda.md#sending-variables). |
