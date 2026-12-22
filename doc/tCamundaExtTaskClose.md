# tCamundaExtTaskClose

Closes a [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md): its HTTP connection and, if JMX monitoring is enabled, its MBean registration. Part of the [tCamunda suite](tCamunda.md).

> **Applies to:** component version 8.4 (`pom.xml`), Camunda 7, code state December 2026.

## How it works

- Connect the component with *OnSubjobOk* to the subjob of the tCamundaExtTaskFetchAndLock, so that it runs after the worker loop has ended.
- It closes the HTTP client and unregisters the MBean. Locked tasks are **not** unlocked; tasks that were fetched but not answered become available again when their lock expires.
- tCamundaExtTaskFetchAndLock closes itself in its *finally* part as well, also after an error. tCamundaExtTaskClose is therefore needed mainly when the worker runs several times in one JVM, for example as child job, so that connections and MBeans are released at once.

The component needs no libraries of its own (setting `noJars`).

## Basic settings

| Setting (UI label) | Internal name | Input | Default | Description |
|---|---|---|---|---|
| Fetch and Lock component | `FETCH_AND_LOCK_COMPONENT` | Selection (component) | – | The tCamundaExtTaskFetchAndLock to close. Empty: the only tCamundaExtTaskFetchAndLock of the job. |

There are no return values.

## Scenario

See [tCamundaExtTaskFetchAndLock](tCamundaExtTaskFetchAndLock.md#scenario-simple-worker): tCamundaExtTaskClose_1 is connected with *OnSubjobOk*.
