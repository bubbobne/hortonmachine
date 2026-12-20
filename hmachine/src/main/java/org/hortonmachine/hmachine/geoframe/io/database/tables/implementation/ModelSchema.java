package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;

/**
 * Defines the metadata of a hydrological model.
 *
 * <p>
 * A model represents a composition of interconnected computational components
 * describing the hydrological processes of interest.
 *
 * <p>
 * Each model is uniquely identified by its identifier and is associated with a
 * collection of component instances and their connections, which define the
 * model structure.
 *
 * <p>
 * Component definitions, input and output ports, and parameter metadata are
 * stored separately and can be retrieved through the self-description mechanism
 * provided by each component.
 *
 * <p>
 * A model can be reused across multiple simulations with different forcing
 * data, initial conditions, parameter values and simulation periods.
 *
 * @see ComponentSchema
 * @see ModelComponentSchema
 * @see ModelConnectionSchema
 * @see SimulationResultSchema
 */
public class ModelSchema extends SimpleAbstractSchema {

	public ModelSchema() {
		super("model", ModelField.class);
	}

	public enum ModelField implements TableField {
		MODEL_ID("model_id", Long.class), MODEL_NAME("model_name", String.class);

		private final String columnName;
		private final Class<?> javaType;

		ModelField(String columnName, Class<?> javaType) {
			this.columnName = columnName;
			this.javaType = javaType;
		}

		@Override
		public String columnName() {
			return columnName;
		}

		@Override
		public Class<?> javaType() {
			return javaType;
		}
	}

	@Override
	protected List<TableField> primaryKey() {
		return List.of(ModelField.MODEL_ID);
	}

	@Override
	protected List<ForeignKey> foreignKeys() {
		return List.of();
	}
}
