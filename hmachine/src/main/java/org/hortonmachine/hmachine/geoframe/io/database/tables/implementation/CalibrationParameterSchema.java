package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.GeoFrameSimpleTable;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;

/**
 *
 * Defines the{@code calibration_params} table, which stores the parameters
 * associated with a calibration and the model to which that calibration
 * belongs.
 *
 * <p>
 * The parameters are stored as a JSON string in {@code json_parameters}. This
 * schema does not define or validate the JSON structure.
 *
 * <p>
 * Each row is identified by {@code calibration_id}.
 * 
 * @author Daniele Andreis
 */
public class CalibrationParameterSchema extends SimpleAbstractSchema {

	public CalibrationParameterSchema() {
		super("calibration_params", CalibrationField.class);
	}

	public enum CalibrationField implements TableField {
		CALIBRATION_ID("calibration_id", Long.class), JSON_PARAMETERS("json_parameters", String.class),
		MODEL_ID("model_id", Long.class);

		private final String columnName;
		private final Class<?> javaType;

		CalibrationField(String columnName, Class<?> javaType) {
			this.columnName = columnName;
			this.javaType = javaType;
		}

		public String columnName() {
			// TODO Auto-generated method stub
			return columnName;
		}

		public Class<?> javaType() {
			// TODO Auto-generated method stub
			return javaType;
		}

	}

	@Override
	protected List<TableField> primaryKey() {
		// TODO Auto-generated method stub
		return List.of(CalibrationField.CALIBRATION_ID);
	}

	@Override
	protected List<ForeignKey> foreignKeys() {
		// TODO Auto-generated method stub
		return List.of(new ForeignKey(CalibrationField.MODEL_ID, GeoFrameSimpleTable.MODEL.name(),
				ModelSchema.ModelField.MODEL_ID));
	}

}