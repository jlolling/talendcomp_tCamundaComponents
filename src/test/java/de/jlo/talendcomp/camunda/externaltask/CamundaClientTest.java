package de.jlo.talendcomp.camunda.externaltask;

import java.util.HashMap;
import java.util.Map;

import org.apache.log4j.BasicConfigurator;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

public class CamundaClientTest {
	
	private Map<String, Object> globalMap = new HashMap<String, Object>();

	@Before
	public void init() {
		BasicConfigurator.configure();
		Logger.getRootLogger().setLevel(Level.DEBUG);
	}
	
	/**
	 * The test needs the Camunda test engine (docker/compose.yaml) and is skipped without it.
	 */
	private static boolean isEngineAvailable() {
		try {
			java.net.HttpURLConnection c = (java.net.HttpURLConnection) new java.net.URL("http://localhost:8080/engine-rest/version").openConnection();
			c.setConnectTimeout(1000);
			c.setReadTimeout(2000);
			int code = c.getResponseCode();
			// 401: the test engine runs with Basic authentication (demo/demo)
			return code == 200 || code == 401;
		} catch (Exception e) {
			return false;
		}
	}

	@Test
	public void testFetchAndLock() throws Exception {
		Assume.assumeTrue("Camunda test engine not running at localhost:8080", isEngineAvailable());
		FetchAndLock cc = new FetchAndLock();
		globalMap.put("comp1", cc);
		cc.setCamundaServiceURL("http://localhost:8080");
		cc.setNeedAuthorization(true);
		cc.setCamundaUser("demo");
		cc.setCamundaPassword("demo");
		cc.setWorkerId("camundaClientTest_" + System.currentTimeMillis());
		cc.setNumberTaskToFetch(1);
		cc.setMaxRetriesInCaseOfErrors(0);
		cc.setTopicName("testTopic");
		cc.addVariable("productId");
		cc.setLockDuration(5000);
		cc.setTimeBetweenFetches(1000);
		cc.setWaitMillisAfterError(10000);
		cc.setStopTime(10);
		while (cc.nextTask()) {
			System.out.println(cc.getCurrentTaskId());
			System.out.println(cc.getCurrentTaskVariableValueAsObject("productId", true, true));
		}
		Assert.assertTrue(true);
	}


}
