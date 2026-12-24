from definitions import ROOT, SOURCES, defs


def test_definitions_load():
    assert defs.get_repository_def().schedule_defs


def test_every_source_has_a_config():
    for source in SOURCES:
        assert (ROOT / source.config).is_file(), source.config