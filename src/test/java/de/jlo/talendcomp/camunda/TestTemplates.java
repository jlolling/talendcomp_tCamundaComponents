package de.jlo.talendcomp.camunda;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import de.jlo.talendcomp.javajet.JetComponent;
import de.jlo.talendcomp.javajet.JetTemplateException;
import de.jlo.talendcomp.javajet.mock.FakeNode;
import de.jlo.talendcomp.javajet.mock.FakeProcess;

/**
 * Translates and compiles all javajet templates (mock-talend-javajet) and generates
 * every phase with the default settings of the component.
 * Finds errors in the template code that otherwise only show up in Talend Studio,
 * and templates reading parameters the _java.xml does not declare.
 */
public class TestTemplates {

	private static Map<String, JetComponent> components;
	private static int expectedCountComponents = 8;
	
	@BeforeClass
	public static void loadComponents() {
		components = JetComponent.loadAll(Paths.get("src/main/components"));
	}

	@Test
	public void testAllComponentsLoaded() {
		assertEquals(expectedCountComponents, components.size());
	}

	@Test
	public void testGenerateWithDefaults() {
		System.out.println("Generate Translators...");
		List<String> errors = new ArrayList<>();
		for (JetComponent component : components.values()) {
			System.out.println("   " + component.getComponentName());
			for (String phase : component.getPhases()) {
				try {
					component.generate(phase, component.createNode(component.getComponentName() + "_1"));
				} catch (JetTemplateException e) {
					errors.add(component.getComponentName() + " " + phase + ": " + e.getMessage());
				}
			}
		}
		assertTrue(String.join("\n", errors), errors.isEmpty());
	}

	private static final String[] RESPONSE_COMPONENTS = {
		"tCamundaExtTaskComplete", "tCamundaExtTaskUpdateVariables", "tCamundaExtTaskBpmnError",
		"tCamundaExtTaskFailure", "tCamundaExtTaskUnlock", "tCamundaExtTaskClose"};

	private String generateResponse(String componentName, int countFetchAndLock, String chosen) {
		JetComponent fetch = components.get("tCamundaExtTaskFetchAndLock");
		JetComponent comp = components.get(componentName);
		FakeProcess job = new FakeProcess("testjob");
		for (int i = 1; i <= countFetchAndLock; i++) {
			job.addNode(fetch.createNode("tCamundaExtTaskFetchAndLock_" + i));
		}
		FakeNode node = job.addNode(comp.createNode(componentName + "_1"));
		if (chosen != null) {
			node.setParam("FETCH_AND_LOCK_COMPONENT", chosen);
		}
		return comp.generate(comp.hasPhase(JetComponent.MAIN) && componentName.endsWith("Close") == false ? JetComponent.MAIN : JetComponent.END, node);
	}

	@Test
	public void testTakeOnlyFetchAndLockIfNotChosen() {
		for (String name : RESPONSE_COMPONENTS) {
			String code = generateResponse(name, 1, null);
			assertTrue(name + ":\n" + code, code.contains("globalMap.get(\"tCamundaExtTaskFetchAndLock_1\")"));
		}
	}

	@Test
	public void testChosenFetchAndLockIsUsed() {
		for (String name : RESPONSE_COMPONENTS) {
			String code = generateResponse(name, 2, "tCamundaExtTaskFetchAndLock_2");
			assertTrue(name + ":\n" + code, code.contains("globalMap.get(\"tCamundaExtTaskFetchAndLock_2\")"));
		}
	}

	@Test
	public void testErrorIfFetchAndLockIsAmbiguousOrMissing() {
		for (String name : RESPONSE_COMPONENTS) {
			if (name.endsWith("Close")) {
				continue; // close does nothing without a component
			}
			String code = generateResponse(name, 2, null);
			assertTrue(name + ":\n" + code, code.contains("contains 2 tCamundaExtTaskFetchAndLock components"));
			code = generateResponse(name, 0, null);
			assertTrue(name + ":\n" + code, code.contains("contains 0 tCamundaExtTaskFetchAndLock components"));
		}
	}

}
