# Talend components for Camunda
Talend components that start Camunda 7 process instances and turn a Talend job into an external task worker.

[Learn about the BPM Engine from Camunda](https://github.com/camunda/camunda-bpm-platform)

The overview, installation, variable handling and known limitations are in the [suite documentation](doc/tCamunda.md).

- [tCamundaStartProcessInstance](doc/tCamundaStartProcessInstance.md): starts a process instance with variables and business key
- [tCamundaExtTaskFetchAndLock](doc/tCamundaExtTaskFetchAndLock.md): fetches and locks the tasks of a topic and delivers them as flow (the root of every worker job)
- [tCamundaExtTaskComplete](doc/tCamundaExtTaskComplete.md): completes a task, optionally with result variables
- [tCamundaExtTaskBpmnError](doc/tCamundaExtTaskBpmnError.md): reports a business error that the process handles at an error event
- [tCamundaExtTaskFailure](doc/tCamundaExtTaskFailure.md): reports a technical failure, the task is retried or gets an incident
- [tCamundaExtTaskUpdateVariables](doc/tCamundaExtTaskUpdateVariables.md): sets process variables without answering the task
- [tCamundaExtTaskUnlock](doc/tCamundaExtTaskUnlock.md): gives a task back without answer
- [tCamundaExtTaskClose](doc/tCamundaExtTaskClose.md): closes the connection of a tCamundaExtTaskFetchAndLock

The components can be downloaded in the Release section of this repository. `doc/tCamunda.docx` is the former manual and is no longer updated.

## Compatibility
The components work with Talend Studio and with [Talaxie](https://talaxie.github.io/) ([talaxie.deilink.fr](https://talaxie.deilink.fr)), the open source alternative to Talend Studio.

## Camunda engine for tests (Docker)
`docker/` contains a local Camunda 7.24 engine (Community Edition) to test the components against.
The official image `camunda/camunda-bpm-platform` is no longer available on Docker Hub, so the image is built
from the Camunda Spring Boot starters on Maven Central (`docker/camunda-engine`).

```bash
docker compose -f docker/compose.yaml up -d --build   # build and start
docker compose -f docker/compose.yaml down            # stop and remove
```

- REST API: `http://localhost:8080/engine-rest` with HTTP Basic authentication, user `demo`, password `demo`. In the components use the Camunda URL `http://localhost:8080` with *Need authentication*.
  Without authentication: `TESTENGINE_REST_AUTH_ENABLED=false docker compose -f docker/compose.yaml up -d`.
  The start URL for tCamundaStartProcessInstance is `http://localhost:8080/engine-rest/engine/default/process-definition/key/`.
- Cockpit, Tasklist, Admin: `http://localhost:8080`, user `demo`, password `demo`.
- Deployed process `testProcess` (`docker/camunda-engine/src/main/resources/bpmn/testProcess.bpmn`):
  start, external task with topic `testTopic`, end. A BPMN error with code `TEST_ERROR` ends it at the error end event.
- Spin is included, so variables of the types `json` and `xml` work as in Camunda Run.
- The database is in memory: every start of the container begins with an empty engine.

Start an instance by hand:
```bash
curl -u demo:demo -X POST -H 'Content-Type: application/json' \
  -d '{"businessKey":"bk1","variables":{"productId":{"value":4711,"type":"Long"}}}' \
  http://localhost:8080/engine-rest/engine/default/process-definition/key/testProcess/start
```
`CamundaClientTest` fetches the tasks of `testTopic` from this engine.

## Release notes

### 8.5
- Security updates: jackson-databind 2.23.1 (was 2.13.4) and json-path 2.10.0 (was 2.8.0). No change in behaviour.

### 8.4
- No more message "Unable to unregister mbean" at the end of a job with JMX and tCamundaExtTaskClose: the connection was closed twice.
- The answer components report an error naming the component when the chosen Fetch and Lock component has not run before, instead of a NullPointerException.
- Date variables are sent in the default format of the Camunda REST API (`yyyy-MM-dd'T'HH:mm:ss.SSSZ`); before, a standard engine refused them. An engine configured with the old format `yyyy-MM-dd'T'HH:mm:ss` must be switched back to the default.
- The lock expiration time is read with its time zone offset. Before, tCamundaExtTaskComplete considered tasks as expired if the engine ran in another time zone than the job.
- tCamundaExtTaskComplete with *Suppress expired task* no longer sends the answer for an expired task.
- Null and missing variables give null in String and Object columns (before the text `"null"` or an empty text). `BUSINESS_KEY` of tCamundaStartProcessInstance is null without business key.
- Authentication works together with the alternate end-point.
- Client errors (HTTP 4xx) are no longer repeated, also a 401 without body (wrong password): repeating it made Camunda lock the user. tCamundaStartProcessInstance does not repeat a start after a read timeout, so an instance cannot be started twice; its *Timeout for requests* is now also the read timeout (before fixed 10 s).
- tCamundaExtTaskFetchAndLock: *Reuse http client for all requests* works, the stop expression works without *Timeout for requests*, and without long polling *Timeout for requests* is the read timeout.
- A base URL ending with `/` works.
- Removed settings without effect: *Process-Instance-ID* of tCamundaExtTaskBpmnError, *Debug* of tCamundaExtTaskUnlock. Corrected the long name of tCamundaExtTaskClose.
- Default alternate end-points use `/engine-rest`. Java 17 is required.
- Documentation as Markdown in `doc/`.
