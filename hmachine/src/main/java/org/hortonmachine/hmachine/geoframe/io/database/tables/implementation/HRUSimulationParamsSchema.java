package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.GeoFrameGeoTable;
import org.hortonmachine.hmachine.geoframe.io.database.tables.GeoFrameSimpleTable;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.ModelComponentSchema.ModelComponentField;

/**
 * * Defines the {@code hru_param} table, which stores simulation parameter
 * values associated with a basin, a simulation and a model component.
 *
 * <p>
 * Each row identifies one parameter by the combination of
 * {@code model_component_id}, {@code basin_id}, {@code simulation_id} and
 * {@code name_key}. The parameter value is stored in {@code value}.
 *
 * <p>
 * The {@code name_key} should identify a parameter declared or recognized by
 * the corresponding model component.
 * 
 * @see ModelComponentSchema
 * @see BasinPolygonSchema
 */

public class HRUSimulationParamsSchema extends SimpleAbstractSchema {

	public HRUSimulationParamsSchema() {
		super("hru_param", HRUSimulationParamsField.class);
	}

	public enum HRUSimulationParamsField implements TableField {
		BASIN_ID("basin_id", Integer.class), // BASIN_ID("basin_id", Integer.class), //
		SIMULATION_ID("simulation_id", Integer.class), //
		MODEL_COMPONENT_ID("model_component_id", Long.class), //
		NAME_KEY("name_key", String.class), //
		VALUE("value", Double.class);

		private final String columnName;
		private final Class<?> javaType;

		HRUSimulationParamsField(String columnName, Class<?> javaType) {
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
		return List.of(HRUSimulationParamsField.MODEL_COMPONENT_ID, HRUSimulationParamsField.BASIN_ID,
				HRUSimulationParamsField.SIMULATION_ID, HRUSimulationParamsField.NAME_KEY);
	}

	@Override
	protected List<ForeignKey> foreignKeys() {
		return List.of(
				new ForeignKey(HRUSimulationParamsField.MODEL_COMPONENT_ID, GeoFrameSimpleTable.MODEL_COMPONENT.name(),
						ModelComponentField.MODEL_COMPONENT_ID),
				new ForeignKey(HRUSimulationParamsField.BASIN_ID, GeoFrameGeoTable.BASIN.name(),
						BasinPolygonSchema.BasinMultiPolygonField.ID),
				new ForeignKey(HRUSimulationParamsField.SIMULATION_ID, GeoFrameSimpleTable.SIMULATION.name(),
						SimulationResultSchema.SimulationField.SIMULATION_ID));
	}
}