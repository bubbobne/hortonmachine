package org.hortonmachine.hmachine.geoframe.io.database.tables;

import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.BasinDataSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.CalibrationParameterSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.ComponentSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.HRUConstantSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.HRUSimulationParamsSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.ModelComponentSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.ModelSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.SimulationResultSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.StationDataSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.TopologySchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.VariableSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.implementation.VariogramSchema;

/**
 * List of tables required for GeoFrame rainfall-runoff simulations.
 * 
 * @author Daniele Andreis
 */
public enum GeoFrameSimpleTable {
	/**
	 * network topology
	 */
	TOPOLOGY(new TopologySchema()),

	/**
	 * Hydro-meteorological observations for each basin.
	 */
	BASINDATA(new BasinDataSchema()),

	/**
	 * Hydro-meteorological from the meteorological network station.
	 */
	STATIONDATA(new StationDataSchema()),

	/**
	 * Prefix used for simulation result tables.
	 */ // station.
	SIMULATION(new SimulationResultSchema()),

	/**
	 * Prefix used for calibration result tables.
	 */
	CALIBRATION(new CalibrationParameterSchema()),

	SIMULATION_PARAMS(new HRUSimulationParamsSchema()),

	/**
	 * list of all variable
	 * 
	 */
	VARIABLE(new VariableSchema()),

	/**
	 * Variograms if running kriging.
	 * 
	 */
	VARIOGRAM(new VariogramSchema()),

	MODEL(new ModelSchema()),

	COMPONENT(new ComponentSchema()),

	MODEL_COMPONENT(new ModelComponentSchema()),

	HRU_CONSTANT(new HRUConstantSchema());

	private SimpleAbstractSchema tableFields;

	GeoFrameSimpleTable(SimpleAbstractSchema tf) {
		this.tableFields = tf;
	}

	public String tableName() {
		return tableFields.tableName();
	}

	@Override
	public String toString() {
		return tableFields.tableName();
	}

	public SimpleAbstractSchema getSchema() {
		return tableFields;
	}

}
