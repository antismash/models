"""Tests for the parameter schema and how jobs store schema parameters"""
from datetime import datetime

import pytest

from antismash_models.job import BaseJob, SyncJob
from antismash_models.parameters import (
    PARAMETERS,
    Parameter,
    SchemaError,
    names_of_type,
    parameters_for_version,
    parse_schema,
)

# A job hash as written by the pre-schema job model, defined independently of the schema,
# to make sure jobs already in Redis stay readable.
LEGACY_HASH = {
    'state': 'done',
    'status': 'done',
    'molecule_type': 'nucl',
    'genefinder': 'prodigal',
    'hmmdetection_strictness': 'relaxed',
    'added': '2024-01-02 03:04:05.000006',
    'last_changed': '2024-01-02 04:05:06',
    'email': 'user@example.com',
    'jobtype': 'antismash8',
    'needs_download': 'False',
    'asf': 'True',
    'rre': 'True',
    'tfbs': 'False',
    'rre_minlength': '50',
    'rre_cutoff': '25.5',
    'from_pos': '1000',
    'to_pos': '2000',
    'sideloads': '["sideload.json"]',
    'target_queues': '[]',
    'trace': '["dispatcher1"]',
}


def test_reads_legacy_hash(sync_db):
    sync_db.hset('job:bacteria-legacy', mapping=LEGACY_HASH)
    job = SyncJob(sync_db, 'bacteria-legacy').fetch()

    assert job.state == 'done'
    assert job.genefinding_tool == 'prodigal'
    assert job.hmmdetection_strictness == 'relaxed'
    assert job.added == datetime.fromisoformat('2024-01-02T03:04:05.000006+00:00')
    assert job.last_changed == datetime.fromisoformat('2024-01-02T04:05:06+00:00')
    assert job.email == 'user@example.com'
    assert job.needs_download is False
    assert job.asf is True
    assert job.rre is True
    assert job.tfbs is False
    assert job.cassis is None
    assert job.rre_minlength == 50
    assert job.rre_cutoff == 25.5
    assert (job.from_pos, job.to_pos) == (1000, 2000)
    assert job.sideloads == ['sideload.json']
    assert job.trace == ['dispatcher1']


@pytest.mark.parametrize('name, value, stored', [
    ('rre', True, 'True'),
    ('rre', False, 'False'),
    ('rre_minlength', 42, '42'),
    ('rre_cutoff', 0.75, '0.75'),
    ('genefinding_tool', 'prodigal', 'prodigal'),
    ('hmmdetection_strictness', 'strict', 'strict'),
    ('sideload_simple', 'NC_003888.3:100-200', 'NC_003888.3:100-200'),
])
def test_parameter_storage(sync_db, name, value, stored):
    job = SyncJob(sync_db, 'bacteria-store')
    setattr(job, name, value)
    job.commit()

    assert sync_db.hget('job:bacteria-store', name) == stored
    assert getattr(SyncJob(sync_db, 'bacteria-store').fetch(), name) == value


# Valid example values for parameters whose type alone doesn't determine one
SAMPLE_VALUES = {
    'sideload_simple': 'NC_003888.3:100-200',
}


def _sample_value(param):
    if param.name in SAMPLE_VALUES:
        return SAMPLE_VALUES[param.name]
    if param.type == 'enum':
        return param.values[-1]
    return {'bool': True, 'int': 7, 'float': 0.5, 'string': 'value'}[param.type]


@pytest.mark.parametrize('param', PARAMETERS.values(), ids=list(PARAMETERS))
def test_every_parameter_round_trips(sync_db, param):
    value = _sample_value(param)
    job = SyncJob(sync_db, 'bacteria-roundtrip')
    setattr(job, param.name, value)
    job.commit()

    fetched = getattr(SyncJob(sync_db, 'bacteria-roundtrip').fetch(), param.name)
    assert fetched == value
    assert type(fetched) is type(value)


def test_genefinding_tool_accepts_all_historical_values(sync_db):
    job = BaseJob(sync_db, 'bacteria-genefinder')
    for value in ('glimmer', 'glimmerhmm', 'prodigal', 'prodigal-m', 'error', 'none'):
        job.genefinding_tool = value
        assert job.genefinding_tool == value

    with pytest.raises(ValueError):
        job.genefinding_tool = 'prodigal_m'


def test_genefinding_tool_legacy_alias(sync_db):
    job = BaseJob(sync_db, '12345678-1234-1234-1234-123456789012')
    job.genefinding_tool = 'prodigal_m'
    assert job.genefinding_tool == 'prodigal-m'


@pytest.mark.parametrize('old_name', ['genefinder', 'genefinding'])
def test_genefinding_tool_old_attribute_names(sync_db, old_name):
    job = BaseJob(sync_db, 'bacteria-old-name')
    with pytest.deprecated_call():
        setattr(job, old_name, 'prodigal')
    assert job.genefinding_tool == 'prodigal'
    with pytest.deprecated_call():
        assert getattr(job, old_name) == 'prodigal'
    with pytest.deprecated_call(), pytest.raises(ValueError):
        setattr(job, old_name, 'bob')


def test_renamed_field_read_from_old_name(sync_db):
    sync_db.hset('job:bacteria-old', mapping={'state': 'queued', 'genefinder': 'prodigal-m'})
    job = SyncJob(sync_db, 'bacteria-old').fetch()
    assert job.genefinding_tool == 'prodigal-m'


def test_renamed_field_current_name_wins(sync_db):
    sync_db.hset('job:bacteria-both', mapping={'genefinding_tool': 'prodigal', 'genefinder': 'glimmerhmm'})
    job = SyncJob(sync_db, 'bacteria-both').fetch()
    assert job.genefinding_tool == 'prodigal'


def test_renamed_field_written_under_current_name_only(sync_db):
    job = SyncJob(sync_db, 'bacteria-new')
    job.genefinding_tool = 'prodigal-m'
    job.commit()
    assert sync_db.hget('job:bacteria-new', 'genefinding_tool') == 'prodigal-m'
    assert not sync_db.hexists('job:bacteria-new', 'genefinder')


def test_names_of_type():
    assert 'rre' in names_of_type('bool')
    assert 'rre_cutoff' in names_of_type('float')
    with pytest.raises(ValueError):
        names_of_type('list')


def _schema(**params):
    return {'schema_version': 1, 'parameters': params}


def test_parse_valid():
    params = parse_schema(_schema(
        foo={'type': 'bool', 'description': 'Foo'},
        bar={'type': 'enum', 'values': ['a', 'b'], 'nullable': True},
    ))
    assert params['foo'].type == 'bool'
    assert params['foo'].description == 'Foo'
    assert params['bar'].values == ('a', 'b')
    assert params['bar'].nullable


@pytest.mark.parametrize('data', [
    {'schema_version': 2, 'parameters': {'foo': {'type': 'bool'}}},
    {'parameters': {'foo': {'type': 'bool'}}},
    {'schema_version': 1, 'parameters': {}},
    {'schema_version': 1, 'parameters': {'foo': {'type': 'bool'}}, 'extra': 1},
    _schema(foo={'type': 'list'}),
    _schema(foo={}),
    _schema(foo={'type': 'bool', 'flag': '--foo'}),
    _schema(foo={'type': 'bool', 'values': ['a']}),
    _schema(foo={'type': 'bool', 'nullable': True}),
    _schema(foo={'type': 'enum'}),
    _schema(foo={'type': 'enum', 'values': []}),
    _schema(foo={'type': 'enum', 'values': ['a', 'a']}),
    _schema(foo={'type': 'enum', 'values': [1]}),
    _schema(foo={'type': 'enum', 'values': {}}),
    _schema(foo={'type': 'enum', 'values': {'x': ['a']}}),
    _schema(foo={'type': 'enum', 'values': {'0': ['a']}}),
    _schema(foo={'type': 'enum', 'values': {'5': []}}),
    _schema(foo={'type': 'enum', 'values': {'5': ['a', 'a']}}),
    _schema(foo={'type': 'enum', 'values': {'5': 'a'}}),
    _schema(foo={'type': 'enum', 'values': {'5': ['a']}, 'introduced': 6}),
    _schema(foo={'type': 'enum', 'values': {'5': ['a'], '8': ['b']}, 'removed': 8}),
    _schema(foo={'type': 'enum', 'values': ['a'], 'nullable': 'yes'}),
    _schema(foo={'type': 'bool', 'description': 3}),
    _schema(_foo={'type': 'bool'}),
    _schema(**{'foo-bar': {'type': 'bool'}}),
    _schema(foo='bool'),
    _schema(foo={'type': ['bool']}),
    _schema(foo={'type': 'bool', 'former_names': 'bar'}),
    _schema(foo={'type': 'bool', 'former_names': ['bar-baz']}),
    _schema(foo={'type': 'bool', 'former_names': ['bar']}, bar={'type': 'bool'}),
    _schema(foo={'type': 'bool', 'former_names': ['baz']}, bar={'type': 'bool', 'former_names': ['baz']}),
    _schema(foo={'type': 'bool', 'former_names': ['foo']}),
    {'schema_version': True, 'parameters': {'foo': {'type': 'bool'}}},
    {'schema_version': 1.0, 'parameters': {'foo': {'type': 'bool'}}},
    _schema(foo={'type': 'bool', 'introduced': 0}),
    _schema(foo={'type': 'bool', 'introduced': '8'}),
    _schema(foo={'type': 'bool', 'removed': True}),
    _schema(foo={'type': 'bool', 'removed': 8.5}),
    _schema(foo={'type': 'bool', 'introduced': 8, 'removed': 8}),
    _schema(foo={'type': 'bool', 'introduced': 9, 'removed': 8}),
])
def test_parse_invalid(data):
    with pytest.raises(SchemaError):
        parse_schema(data)


@pytest.mark.parametrize('introduced, removed, supported', [
    (None, None, {5, 8, 9}),
    (8, None, {8, 9}),
    (None, 9, {5, 8}),
    (6, 9, {8}),
])
def test_supported_in(introduced, removed, supported):
    param = Parameter(name='foo', type='bool', introduced=introduced, removed=removed)
    assert {v for v in (5, 8, 9) if param.supported_in(v)} == supported


def test_parse_versions():
    params = parse_schema(_schema(foo={'type': 'bool', 'introduced': 7, 'removed': 9}))
    assert params['foo'].introduced == 7
    assert params['foo'].removed == 9


def test_parameters_for_version():
    # matches the dispatcher only passing --cb-subclusters to antismash8 jobs
    assert 'subclusterblast' in parameters_for_version(8)
    assert 'subclusterblast' not in parameters_for_version(9)
    assert 'rre' in parameters_for_version(9)


def test_values_by_version():
    params = parse_schema(_schema(foo={'type': 'enum', 'values': {'3': ['a', 'b'], '5': ['b', 'c'], '8': ['c']}}))
    foo = params['foo']
    assert foo.values
    assert set(foo.values) == {'a', 'b', 'c'}
    assert foo.values_for(1) == ('a', 'b')
    assert foo.values_for(4) == ('a', 'b')
    assert foo.values_for(5) == ('b', 'c')
    assert foo.values_for(9) == ('c',)


def test_values_plain_list():
    params = parse_schema(_schema(
        foo={'type': 'enum', 'values': ['a', 'b'], 'introduced': 5, 'removed': 8},
        bar={'type': 'bool'},
    ))
    assert params['foo'].values_for(4) is None
    assert params['foo'].values_for(5) == ('a', 'b')
    assert params['foo'].values_for(8) is None
    assert params['bar'].values_for(5) is None


def test_genefinder_values():
    genefinder = PARAMETERS['genefinding_tool']
    assert 'glimmer' in genefinder.values_for(4)
    assert 'glimmerhmm' in genefinder.values_for(7)
    assert 'error' not in genefinder.values_for(4)
    assert 'glimmerhmm' not in genefinder.values_for(8)


def test_values_by_version_read_only():
    foo = parse_schema(_schema(foo={'type': 'enum', 'values': {'3': ['a']}}))['foo']
    with pytest.raises(TypeError):
        foo.values_by_version[5] = ('b',)


def test_job_field_stub_is_current():
    from antismash_models.generate_job_fields import OUTPUT, render

    assert OUTPUT.read_text(encoding="utf-8") == render(), "Run python -m antismash_models.generate_job_fields"
