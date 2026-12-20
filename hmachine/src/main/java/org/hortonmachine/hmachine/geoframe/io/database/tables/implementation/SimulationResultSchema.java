package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.Date;
import java.util.List;

import org.hortonmachine.gears.utils.time.ETimeUtilities;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;

/**
 * 
 * 
 * @author Daniele Andreis
 */
public class SimulationResultSchema extends SimpleAbstractSchema {
	private final static String PREFIX = "simulation_";

	public SimulationResultSchema() {
		super(PREFIX + ETimeUtilities.INSTANCE.TIMESTAMPFORMATTER_UTC.format(new Date())
				+ "_water_budget_simulation_discharge", SimulationField.class);
		// TODO Auto-generated constructor stub
	}

	public enum SimulationField implements TableField {
		SIMULATION_ID("simulation_id",Integer.class),
		TS("timestamp", Long.class),
		BASIN_ID("basin_id", Long.class);

		private final String columnName;
		private final Class<?> javaType;

		SimulationField(String columnName, Class<?> javaType) {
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
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	protected List<ForeignKey> foreignKeys() {
		// TODO Auto-generated method stub
		return null;
	}

}