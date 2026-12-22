# Talend component to work with Camunda external tasks
## tCamundaExtTaskFetchAndLock
This component fetch and locks tasks from the Camunda engine
## tCamundaExtTaskComplete
This component sends the complete response to the Camunda engine
## tCamundaExtTaskBpmnError
This component sends a BPMN Error response to the Camunda engine
## tCamundaExtTaskUpdateVariables
This component updates or sets the values of the Camunda process
## tCamundaExtTaskFailure
This component sends a technical failure response to the Camunda engine
## tCamundaExtTaskUnlock
This component sends a unlock response to the Camunda engine
## tCamundaExtTaskClose
This component close the connection to the Camunda engine

## Camunda engine for tests (Docker)
`docker/` contains a local Camunda 7.24 engine (Community Edition) to test the components against.
The official image `camunda/camunda-bpm-platform` is no longer available on Docker Hub, so the image is built
from the Camunda Spring Boot starters on Maven Central (`docker/camunda-engine`).

```bash
docker compose -f docker/compose.yaml up -d --build   # build and start
docker compose -f docker/compose.yaml down            # stop and remove
```

- REST API: `http://localhost:8080/engine-rest` (no authentication); as Camunda URL in the components use `http://localhost:8080`.
  The start URL for tCamundaStartProcessInstance is `http://localhost:8080/engine-rest/engine/default/process-definition/key/`.
- Cockpit, Tasklist, Admin: `http://localhost:8080`, user `demo`, password `demo`.
- Deployed process `testProcess` (`docker/camunda-engine/src/main/resources/bpmn/testProcess.bpmn`):
  start, external task with topic `testTopic`, end. A BPMN error with code `TEST_ERROR` ends it at the error end event.
- The database is in memory: every start of the container begins with an empty engine.

Start an instance by hand:
```bash
curl -X POST -H 'Content-Type: application/json' \
  -d '{"businessKey":"bk1","variables":{"productId":{"value":4711,"type":"Long"}}}' \
  http://localhost:8080/engine-rest/engine/default/process-definition/key/testProcess/start
```
`CamundaClientTest` fetches the tasks of `testTopic` from this engine.
