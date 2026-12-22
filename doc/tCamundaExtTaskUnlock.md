# tCamundaExtTaskUnlock

Removes the lock of an external task without answering it. The task can be fetched again at once, by this or another worker. Part of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7, code state December 2026.
> The column *Input* of the tables is explained in [Parameter input kinds](tCamunda.md#parameter-input-kinds).

## How it works

- The component unlocks the **current task** of the selected [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md), or the task whose id is given in *Task-ID*.
- It runs once per incoming row, or once per iteration if it has no input flow.
- Unlike [tCamundaExtTaskFailure](tCamundaExtTaskFailure.md), unlock does not change the retries and creates no incident. Use it if the worker cannot process the task **now** but the task is fine, for example because the worker is shutting down or a resource is busy.
- Without unlock the task would be fetched again only after its lock has expired.

The component needs no libraries of its own (setting `noJars`); the job must contain the tCamundaExtTaskFetchAndLock.

## Basic settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Fetch and Lock component | `FETCH_AND_LOCK_COMPONENT` | Selection (component) | – | The tCamundaExtTaskFetchAndLock whose task is unlocked. Empty: the only tCamundaExtTaskFetchAndLock of the job. |
| Provide Task-ID separately | `TAKE_TASK_ID_FROM_DATA` | Check box | off | On: the task is given by *Task-ID* instead of the current task. Needed in bulk mode. |
| Task-ID | `TASK_ID` | Java code (String) | – | Only with the option above: the id of the task. |

## Return values

| Name | Type | Available | Description |
|---|---|---|---|
| `NB_LINE` | Integer | after | Number of unlocked tasks |
| `ERROR_MESSAGE` | String | after | Message of the error that stopped the component |

## Scenario

A worker for tests only looks at the tasks and gives them back:

![Fetch, log and unlock](tCamundaExtTaskFetchAndLock_demo.png)

The tasks stay in the topic and can be processed later by the real worker. Do not run such a job together with a real worker: tasks it fetches are not available to the other worker during that time.

## Troubleshooting

| Message | Cause and solution |
|---|---|
| `External task with id ... does not exist` | The task was answered already, or the id is wrong. |
| `Fetch and Lock is configured to return all fetched tasks at once as array ...` | Bulk mode: switch on *Provide Task-ID separately*. |
