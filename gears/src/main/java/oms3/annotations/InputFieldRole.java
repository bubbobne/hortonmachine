package oms3.annotations;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Defines the functional role of an input field within a modelling component.
 *
 * <p>The role describes how an input is used by the component and provides
 * metadata for model configuration, calibration and simulation management.</p>
 *
 * <p>This annotation complements the OMS3 {@code @In} annotation.
 * It does not determine whether a parameter is actually calibrated
 * in a specific simulation experiment.</p>
 *
 * @author Daniele Andreis
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.FIELD)
public @interface InputFieldRole {

    Type value();

    /**
     * Functional classification of component inputs.
     */
    public enum Type {

        /**
         * A model parameter that can potentially be estimated through
         * calibration or assigned from measurements or literature.
         *
         * Examples include saturated hydraulic conductivity, porosity
         * and reservoir recession coefficients.
         */
        PARAMETER,

        /**
         * An external driving variable supplied to the model and
         * treated as prescribed during the simulation.
         *
         * Examples include precipitation, air temperature,
         * solar radiation and atmospheric pressure.
         */
        FORCING,

        /**
         * A value used to initialize the model at the beginning
         * of a simulation.
         *
         * Examples include initial soil moisture, initial pressure
         * head and initial reservoir storage.
         */
        INITIAL_CONDITION,

        /**
         * A prescribed value or relation imposed at the boundary
         * of the modelling domain.
         *
         * Examples include prescribed hydraulic heads,
         * boundary fluxes and upstream discharge.
         */
        BOUNDARY_CONDITION,

        /**
         * A numerical, operational or software setting that controls
         * the execution of the component.
         *
         * Examples include file paths, numerical tolerances,
         * maximum iteration counts and execution options.
         */
        CONFIGURATION,

        /**
         * Data supplied to the component for processing, evaluation
         * or supporting calculations.
         *
         * Examples include observed discharge for model evaluation,
         * digital elevation models and spatial reference datasets.
         * 
         * Maybe used only in objective function????
         */
        DATA
    }
}