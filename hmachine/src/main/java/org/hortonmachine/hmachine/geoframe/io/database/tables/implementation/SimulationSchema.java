package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema.ForeignKey;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;

/**
 * Stores the metadata of each model simulation run.
 *
 * <p>Each record identifies one execution of a model. It can optionally
 * reference the calibration whose parameter values were used. Time-dependent
 * results should be stored separately and reference {@code simulation_id}.
 *
 * <p>The encoding and unit used for the timestamp fields must be consistent
 * with the rest of the database.
 *
 * @see ModelSchema
 * @see ClaibrationParameterSchema
 */
public class SimulationSchema extends SimpleAbstractSchema {

    public SimulationSchema() {
        super("simulation", SimulationField.class);
    }

    /** Fields describing one simulation run. */
    public enum SimulationField implements TableField {
        SIMULATION_ID("simulation_id", Long.class),
        SIMULATION_NAME("simulation_name", String.class),
        MODEL_ID("model_id", Long.class),
        CALIBRATION_ID("calibration_id", Long.class),
        START_TS("start_ts", Long.class),
        END_TS("end_ts", Long.class),
        CREATED_TS("created_ts", Long.class),
        STATUS("status", String.class),
        DESCRIPTION("description", String.class);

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
        return List.of(SimulationField.SIMULATION_ID);
    }

    @Override
    protected List<ForeignKey> foreignKeys() {
        return List.of(
            new ForeignKey(
                SimulationField.MODEL_ID,
                "model",
                ModelSchema.ModelField.MODEL_ID
            ),
            new ForeignKey(
                SimulationField.CALIBRATION_ID,
                "calibration_params",
                ClaibrationParameterSchema.CalibrationField.CALIBRATION_ID
            )
        );
    }
}
