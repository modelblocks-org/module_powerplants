"""Rules for the hydropower special case."""


rule hydropower_dams:
    input:
        dams=rules.prepare_hydropower.output.dams_path,
        powerplants=workflow.pathvars.apply("<powerplants>").format(
            shapes="{shapes}",
            adjustment="unadjusted",
            category="hydropower",
        ),
    output:
        dams="<dams>",
    log:
        "<logs>/{shapes}/hydropower_dams.log",
    conda:
        "../envs/module.yaml"
    message:
        "Selecting the dams of the hydropower powerplants in {wildcards.shapes}."
    script:
        "../scripts/hydropower_dams.py"
