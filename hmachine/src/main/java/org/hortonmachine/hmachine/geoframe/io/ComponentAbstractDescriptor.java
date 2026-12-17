package org.hortonmachine.hmachine.geoframe.io;

import java.util.Map;
import java.util.TreeMap;
import java.lang.reflect.Field;
import com.fasterxml.jackson.core.JsonProcessingException;

import oms3.annotations.Description;
import oms3.annotations.In;
import oms3.annotations.Role;
import oms3.annotations.Unit;
import tools.jackson.databind.ObjectMapper;

/**
 * Abstract base class for self-describing computational components.
 *
 * <p>
 * Provides common functionality for automatically retrieving component metadata
 * through Java reflection.
 *
 * <p>
 * Each computational component extending this class inherits a common
 * self-description mechanism that can be used to automatically populate the
 * component catalog.
 * 
 * 
 * @author Daniele Andreis
 */
public class ComponentAbstractDescriptor {
	/**
	 * Returns the fully qualified name of the concrete component class.
	 *
	 * @return the fully qualified class name, including its package
	 */
	public final String getSignature() {
		return getClass().getName();
	}

	public final String getName() {
		return getClass().getSimpleName();
	}

	public final String getVersion() {
		return getClass().getPackage().getImplementationVersion();
	}

	/**
	 * Retrieves the metadata of all public input variables annotated with
	 * {@link In}.
	 *
	 * <p>
	 * For each input variable, the description, Java data type and unit of
	 * measurement are automatically retrieved.
	 * 
	 * Pay attention, in ERM all parameters have they annotation @see {@link Role}
	 *
	 * @return a map containing input variable names and their metadata
	 */
	public final ComponentDescriptor getComponentDescriptors() {

		Map<String, VariableDescriptor> datas = new TreeMap<>();
		Map<String, VariableDescriptor> parameters = new TreeMap<>();
		Map<String, VariableDescriptor> output = new TreeMap<>();

		for (Field field : getClass().getFields()) {

			boolean isIn = field.isAnnotationPresent(In.class);
			boolean isOut = field.isAnnotationPresent(In.class);

			if (!isIn || isOut) {
				continue;
			}

			Description description = field.getAnnotation(Description.class);
			Unit unit = field.getAnnotation(Unit.class);

			VariableDescriptor descriptor = new VariableDescriptor(description != null ? description.value() : null,
					field.getGenericType().getTypeName(), unit != null ? unit.value() : null);

			Role role = field.getAnnotation(Role.class);
			if (role != null && role.value().equals(Role.PARAMETER)) {
				parameters.put(field.getName(), descriptor);

			} else if (isIn) {
				datas.put(field.getName(), descriptor);
			} else {
				output.put(field.getName(), descriptor);

			}
		}

		return new ComponentDescriptor(datas, parameters, output);
	}

	/**
	 * Serializes the input variable metadata into a JSON string suitable for
	 * database storage.
	 *
	 * @return the JSON representation of the component inputs
	 * @throws IllegalStateException if serialization fails
	 */
	public final String getDescription() {
		try {
			ObjectMapper MAPPER = new ObjectMapper();
			return MAPPER.writeValueAsString(getComponentDescriptors());
		} catch (Exception e) {
			throw new IllegalStateException("Unable to serialize input metadata for component " + getSignature(), e);
		}
	}

	public record VariableDescriptor(String description, String type, String unit) {
	}

	public record ComponentDescriptor(Map<String, VariableDescriptor> inputVariable, Map<String, VariableDescriptor> parameters,
			Map<String, VariableDescriptor> outputVariable

	) {
	}

}
