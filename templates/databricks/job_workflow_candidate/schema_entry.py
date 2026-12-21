"""Reserved Git schema-evolve entry; explicitly UNWIRED, never run local Worker.

Authenticated workflow runtime must consume fixed A/V/C and physical observations,
perform all scoped evolutions, and verify before permitting any ODS build. Missing
integration is a failure, not an approval flag or a skipped-success task.
"""

def main():
    raise RuntimeError('Schema workflow entry UNWIRED; no authenticated evolution or write authorized')


if __name__ == '__main__':main()
