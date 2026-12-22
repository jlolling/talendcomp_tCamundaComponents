# tCamundaExtTaskBpmnError

Answers an external task with a **BPMN error**: a business problem that the process handles itself, for example "customer not found". The process continues at the error boundary event with the same error code. Part of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7, code state December 2026.
> The column *Input* of the tables is explained in [Parameter input kinds](tCamunda.md#parameter-input-kinds).

## How it works

- The component answers the **current task** of the selected [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md), or the task whose id is given in *Task-ID*.
- It runs once per incoming row, or once per iteration if it has no input flow.
- The engine looks for an error event that catches the **error code**: a boundary error event at the task, or an error event subprocess. The process continues there.
- If no event catches the code, the engine ends this path of the process **without an error or incident**; the instance can end. Test the error codes of a model therefore carefully.
- For technical problems (database not reachable, timeout) use [tCamundaExtTaskFailure](tCamundaExtTaskFailure.md) instead: it lets the engine retry the task.

The component needs no libraries of its own (setting `noJars`); the job must contain the tCamundaExtTaskFetchAndLock.

## Basic settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Fetch and Lock component | `FETCH_AND_LOCK_COMPONENT` | Selection (component) | – | The tCamundaExtTaskFetchAndLock whose task is answered. Empty: the only tCamundaExtTaskFetchAndLock of the job. |
| Schema BPMN Error Response | `SCHEMA` | Schema (fixed) | – | `errorCode` (String, not nullable) and `errorMessage` (String). |
| Use values from incoming flow | `TAKE_VALUE_FROM_FLOW` | Check box | on | On: code and message come from the columns `errorCode` and `errorMessage` of the incoming row. Off: from the two fields below. |
| Error Code | `ERROR_CODE` | Java code (String) | – | Only without values from the flow. The error code, as in the *Error code* of the error in the BPMN model, for example `"CUSTOMER_NOT_FOUND"`. Must not be empty. |
| Error Message | `ERROR_MESSAGE` | Java code (String) | – | Only without values from the flow. Text describing the error; can be empty. The engine stores it in the variable named in *Error message variable* of the error event, if one is set. |
| Provide Task-ID separately | `TAKE_TASK_ID_FROM_DATA` | Check box | off | On: the task is given by *Task-ID* instead of the current task. Needed in bulk mode. |
| Task-ID | `TASK_ID` | Java code (String) | – | Only with the option above: the id of the task. |

An incoming row whose `errorCode` is empty stops the job with `sending bpmnError failed: errorCode cannot be null or empty!`.

## Return values

| Name | Type | Available | Description |
|---|---|---|---|
| `NB_LINE` | Integer | after | Number of BPMN errors sent |
| `ERROR_MESSAGE` | String | after | Message of the error that stopped the component |

## Scenario

The process `testProcess` of the [test engine](tCamunda.md#test-engine) has a boundary error event with the code `TEST_ERROR` at its external task.

1. In the worker job, add a `tMap` output `bpmnError` with a filter for the tasks that cannot be processed, for example `row1.productId == null`.
2. Map `"TEST_ERROR"` to `errorCode` and a text to `errorMessage`, and connect the output to a tCamundaExtTaskBpmnError.
3. The instances of these tasks end in the end event *Error handled*. In Cockpit the history shows the path.

## Troubleshooting

| Message or effect | Cause and solution |
|---|---|
| `sending bpmnError failed: errorCode cannot be null or empty!` | The error code is empty. |
| The process ends instead of following the error path | No error event catches the code. Compare the code with the *Error code* in the model (upper and lower case). |
| `External task with id ... does not exist` | The task was answered already, or the id is wrong. |
| `Fetch and Lock is configured to return all fetched tasks at once as array ...` | Bulk mode: switch on *Provide Task-ID separately*. |
