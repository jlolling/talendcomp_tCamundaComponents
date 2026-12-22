# tCamundaExtTaskUpdateVariables

Sets process variables of the process instance of an external task, without answering the task. Useful to store intermediate results or a progress state while a long task is still running. Part of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7, code state December 2026.
> The column *Input* of the tables is explained in [Parameter input kinds](tCamunda.md#parameter-input-kinds).

## How it works

- The component updates the variables of the **process instance of the current task** of the selected [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md), or of the instance given in *Process-Instance-ID*.
- It runs once per incoming row, or once per iteration if it has no input flow.
- The variables are set on the process instance (global scope). Existing variables with the same name are overwritten, others are created.
- The task stays locked; it still needs an answer, for example with [tCamundaExtTaskComplete](tCamundaExtTaskComplete.md). Variables that are only results of the task are better sent with the complete answer.
- The lock of the task is not checked and not extended.

The component needs no libraries of its own (setting `noJars`); the job must contain the tCamundaExtTaskFetchAndLock.

## Basic settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Fetch and Lock component | `FETCH_AND_LOCK_COMPONENT` | Selection (component) | – | The tCamundaExtTaskFetchAndLock that delivers the task. Empty: the only tCamundaExtTaskFetchAndLock of the job. |
| Schema Variables | `SCHEMA` | Schema | – | One column per variable. |
| Use values from incoming flow | `TAKE_VALUE_FROM_FLOW` | Check box | on | On: the values come from the columns of the incoming row with the same name. Off: from the *Value* column of the table *Variables*. |
| Variables | `VARIABLES` | Table | – | One row per schema column: *Use*, *Camunda Variable Name*, *Value*, *Value type*, *Java object type*. Described in [Sending variables](tCamunda.md#sending-variables). |
| Provide process-instance-id separately | `TAKE_PROCESS_INSTANCE_ID_FROM_DATA` | Check box | off | On: the process instance is given by *Process-Instance-ID* instead of the instance of the current task. Needed in bulk mode. |
| Process-Instance-ID | `PROCESS_INSTANCE_ID` | Java code (String) | – | Only with the option above: id of the process instance, for example the `processInstanceId` of a task in the task array. |

A null value in a column that is not nullable stops the job with `Variable ... cannot be null`.

With *Provide process-instance-id separately* any running process instance can be changed, not only one with a fetched task.

## Return values

| Name | Type | Available | Description |
|---|---|---|---|
| `NB_LINE` | Integer | after | Number of updates sent |
| `ERROR_MESSAGE` | String | after | Message of the error that stopped the component |

## Scenario

See the worker in [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md#scenario-simple-worker): one output of the `tMap` writes a variable into the process and leaves the task open.

## Troubleshooting

| Message | Cause and solution |
|---|---|
| `Cannot modify variables for process instance ...: execution ... doesn't exist` | The process instance has ended or the id is wrong. |
| `Fetch and Lock is configured to return all fetched tasks at once as array ...` | Bulk mode: switch on *Provide process-instance-id separately*. |
| `Cannot convert value ... of type 'date'` | The REST API of the engine uses another date format, see [Known limitations](tCamunda.md#known-limitations). |
| `Unsupported value type 'json'` | The engine has no Spin plugin, see [Sending variables](tCamunda.md#sending-variables). |
