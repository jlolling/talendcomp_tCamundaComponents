package de.jlo.talendcomp.camunda;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.TimeZone;

import javax.management.ObjectName;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import de.jlo.talendcomp.camunda.externaltask.FetchAndLock;
import de.jlo.talendcomp.camunda.externaltask.Response;
import de.jlo.talendcomp.camunda.process.ProcessInstance;

/**
 * Tests of the library against a small local HTTP server which plays the Camunda REST API.
 * No Camunda engine needed.
 */
public class TestClientWithMockServer {

	private HttpServer server;
	private String baseUrl;
	/** paths of all requests received */
	private final List<String> requests = Collections.synchronizedList(new ArrayList<>());
	private volatile int status = 200;
	private volatile String responseBody = "{}";
	private volatile long delayMillis = 0;

	@Before
	public void startServer() throws IOException {
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.start();
		baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
	}

	@After
	public void stopServer() {
		server.stop(0);
	}

	private void handle(HttpExchange exchange) throws IOException {
		requests.add(exchange.getRequestURI().getPath());
		exchange.getRequestBody().readAllBytes();
		if (delayMillis > 0) {
			try {
				Thread.sleep(delayMillis);
			} catch (InterruptedException e) {
				// ignore
			}
		}
		byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		if (status == 204 || body.length == 0) {
			exchange.sendResponseHeaders(status, -1);
		} else {
			exchange.sendResponseHeaders(status, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		}
		exchange.close();
	}

	private HttpClient createClient(int maxRetries) throws Exception {
		HttpClient client = new HttpClient(baseUrl, null, null, 2000, 2000);
		client.setMaxRetriesInCaseOfErrors(maxRetries);
		client.setWaitMillisAfterError(1L);
		return client;
	}

	@Test
	public void testClientErrorIsNotRepeated() throws Exception {
		status = 404;
		responseBody = "{\"message\":\"not found\"}";
		HttpClient client = createClient(3);
		try {
			client.post(baseUrl + "/test", new ObjectMapper().createObjectNode(), true);
			fail("404 must fail");
		} catch (Exception e) {
			assertTrue(e.getMessage(), e.getMessage().contains("Not repeated"));
		}
		assertEquals(1, requests.size());
	}

	@Test
	public void testUnauthorizedWithoutBodyIsNotRepeated() throws Exception {
		status = 401;
		responseBody = "";
		HttpClient client = createClient(3);
		try {
			client.post(baseUrl + "/test", new ObjectMapper().createObjectNode(), true);
			fail("401 must fail");
		} catch (Exception e) {
			// a wrong password must not be repeated: Camunda locks the user after failed logins
			assertTrue(e.getMessage(), e.getMessage().contains("Not repeated"));
			assertTrue(e.getMessage(), e.getMessage().contains("status-code: 401"));
		}
		assertEquals(1, requests.size());
	}

	@Test
	public void testServerErrorIsRepeated() throws Exception {
		status = 500;
		HttpClient client = createClient(2);
		try {
			client.post(baseUrl + "/test", new ObjectMapper().createObjectNode(), true);
			fail("500 must fail");
		} catch (Exception e) {
			assertTrue(e.getMessage(), e.getMessage().contains("No retry left"));
		}
		assertEquals(3, requests.size());
	}

	@Test
	public void testReadTimeoutNotRepeatedIfSwitchedOff() throws Exception {
		delayMillis = 600;
		HttpClient client = new HttpClient(baseUrl, null, null, 2000, 100);
		client.setMaxRetriesInCaseOfErrors(3);
		client.setWaitMillisAfterError(1L);
		client.setRetryAfterReadTimeout(false);
		try {
			client.post(baseUrl + "/test", new ObjectMapper().createObjectNode(), true);
			fail("read timeout expected");
		} catch (Exception e) {
			assertTrue(e.getMessage(), e.getMessage().contains("Not repeated"));
		}
		assertEquals(1, requests.size());
	}

	@Test
	public void testProcessInstanceDoesNotRepeatAfterReadTimeout() {
		assertFalse(new ProcessInstance().isRetryAfterReadTimeout());
	}

	@Test
	public void testAlternateEndpointWithAuthentication() throws Exception {
		FetchAndLock fetchAndLock = new FetchAndLock();
		fetchAndLock.setAlternateEndpoint(baseUrl + "/engine-rest/engine/default/external-task");
		fetchAndLock.setCamundaUser("demo");
		fetchAndLock.setCamundaPassword("demo");
		// failed before with MalformedURLException
		fetchAndLock.getHttpClient();
		fetchAndLock.close();
	}

	@Test
	public void testBaseUrlWithTrailingSlash() {
		FetchAndLock fetchAndLock = new FetchAndLock();
		fetchAndLock.setCamundaServiceURL("http://host:8080/");
		assertEquals("http://host:8080/engine-rest/engine/default/external-task", fetchAndLock.getExternalTaskEndpointURL());
	}

	@Test
	public void testDateVariableInCamundaFormat() throws Exception {
		ObjectNode request = new ObjectMapper().createObjectNode();
		new ProcessInstance().addVariableNode(request, "d", new Date(0), null, null, null);
		String value = request.path("d").path("value").asText();
		assertEquals("Date", "date", request.path("d").path("type").asText());
		// yyyy-MM-dd'T'HH:mm:ss.SSSZ
		assertTrue(value, value.matches("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3}[+-]\\d{4}"));
		SimpleDateFormat sdf = new SimpleDateFormat(CamundaClient.CAMUNDA_DATE_PATTERN);
		assertEquals(0L, sdf.parse(value).getTime());
	}

	@Test
	public void testLockExpirationTimeRespectsOffset() throws Exception {
		Date utc = FetchAndLock.parseLockExpirationTime("2026-12-22T21:31:22.430+0000");
		SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");
		sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
		assertEquals("2026-12-22 21:31:22.430", sdf.format(utc));
		Date cet = FetchAndLock.parseLockExpirationTime("2026-12-22T22:31:22.430+0100");
		assertEquals(utc, cet);
		assertEquals(utc, FetchAndLock.parseLockExpirationTime("2026-12-22T21:31:22.430Z"));
		assertNull(FetchAndLock.parseLockExpirationTime(""));
	}

	private static final String TASK_TEMPLATE = "[{\"id\":\"task1\",\"processInstanceId\":\"pi1\",\"workerId\":\"w\","
			+ "\"topicName\":\"t\",\"lockExpirationTime\":\"%s\","
			+ "\"variables\":{\"nullString\":{\"type\":\"Null\",\"value\":null},\"text\":{\"type\":\"String\",\"value\":\"abc\"}}}]";

	private FetchAndLock fetchOneTask(String lockExpirationTime) throws Exception {
		responseBody = String.format(TASK_TEMPLATE, lockExpirationTime);
		FetchAndLock fetchAndLock = new FetchAndLock();
		fetchAndLock.setCamundaServiceURL(baseUrl);
		fetchAndLock.setWorkerId("w");
		fetchAndLock.setTopicName("t");
		fetchAndLock.addVariable("nullString");
		fetchAndLock.addVariable("text");
		fetchAndLock.setupLongPolling(false, null);
		assertTrue(fetchAndLock.nextTask());
		return fetchAndLock;
	}

	@Test
	public void testNullAndMissingVariablesGiveNull() throws Exception {
		FetchAndLock fetchAndLock = fetchOneTask("2099-01-01T00:00:00.000+0000");
		assertNull(fetchAndLock.getCurrentTaskVariableValueAsString("nullString", true, true));
		assertNull(fetchAndLock.getCurrentTaskVariableValueAsString("notThere", true, true));
		assertNull(fetchAndLock.getCurrentTaskVariableValueAsObject("nullString", true, true));
		assertEquals("abc", fetchAndLock.getCurrentTaskVariableValueAsString("text", false, false));
		fetchAndLock.close();
	}

	@Test
	public void testSuppressedExpiredTaskIsNotSent() throws Exception {
		FetchAndLock fetchAndLock = fetchOneTask("2000-01-01T00:00:00.000+0000");
		Response response = new Response(fetchAndLock);
		response.setSuppressExpiredTasks(true);
		status = 204;
		requests.clear();
		response.complete();
		assertTrue(response.isCurrentTaskExpired());
		assertTrue("complete must not be sent: " + requests, requests.isEmpty());
		fetchAndLock.close();
	}

	@Test
	public void testCompleteNotExpiredTask() throws Exception {
		FetchAndLock fetchAndLock = fetchOneTask("2099-01-01T00:00:00.000+0000");
		Response response = new Response(fetchAndLock);
		status = 204;
		requests.clear();
		response.complete();
		assertFalse(response.isCurrentTaskExpired());
		assertEquals(Collections.singletonList("/engine-rest/engine/default/external-task/task1/complete"), requests);
		fetchAndLock.close();
	}

	@Test
	public void testResponseUsesNewClientOfFetchAndLock() throws Exception {
		FetchAndLock fetchAndLock = fetchOneTask("2099-01-01T00:00:00.000+0000");
		fetchAndLock.setReuseHttpClientForAllRequests(false);
		Response response = new Response(fetchAndLock);
		// the next fetch closes the client and creates a new one, the response must still work
		assertTrue(fetchAndLock.nextTask());
		status = 204;
		response.complete();
		fetchAndLock.close();
	}

	@Test
	public void testStartWithoutBusinessKey() throws Exception {
		responseBody = "{\"id\":\"pi1\",\"businessKey\":null,\"ended\":false,\"suspended\":false}";
		ProcessInstance processInstance = new ProcessInstance();
		processInstance.setCamundaServiceURL(baseUrl);
		processInstance.setProcessDefinitionKey("testProcess");
		processInstance.start();
		assertEquals("pi1", processInstance.getProcessInstanceId());
		assertNull(processInstance.getBusinessKey());
		assertEquals(Boolean.FALSE, processInstance.getProcessInstanceEnded());
		processInstance.close();
	}

	@Test
	public void testCloseTwiceUnregistersMBeanOnce() throws Exception {
		FetchAndLock fetchAndLock = new FetchAndLock();
		fetchAndLock.setCamundaServiceURL(baseUrl);
		fetchAndLock.setWorkerId("w-close-twice");
		fetchAndLock.setTopicName("t");
		fetchAndLock.registerMBean();
		ObjectName name = new ObjectName("de.jlo.talendcomp.camundExtTask:type=CamundaExtTaskInfo,topic=t,workerId=w-close-twice");
		assertTrue(ManagementFactory.getPlatformMBeanServer().isRegistered(name));
		PrintStream originalErr = System.err;
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		System.setErr(new PrintStream(err, true));
		try {
			fetchAndLock.close(); // tCamundaExtTaskClose
			fetchAndLock.close(); // finally part of tCamundaExtTaskFetchAndLock
		} finally {
			System.setErr(originalErr);
		}
		assertFalse(ManagementFactory.getPlatformMBeanServer().isRegistered(name));
		assertFalse(err.toString(), err.toString().contains("Unable to unregister mbean"));
	}

}
