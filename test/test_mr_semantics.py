"""Semantic counterexamples use synthetic headers, never PACS or patient data."""
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from pydicom.dataset import Dataset, FileDataset, FileMetaDataset
from pydicom.multival import MultiValue
from pydicom.sequence import Sequence
from pydicom.uid import ExplicitVRLittleEndian, EnhancedMRImageStorage, generate_uid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.core.mr_clean import (process_mri_dataframe, load_mr_clean_config, detect_fat_suppression,
                               get_subtype_suffix, build_v2_dataframe, generate_standardized_name)
from src.core.mr_semantics import (parse_multivalue, contrast_attributes, fat_attributes,
                                  build_semantics, acquisition_time, water_fat_component)
from src.core.mr_index import (build_mr_frame_index, representative_metadata, attach_mr_index)


@pytest.fixture
def cfg():
    return load_mr_clean_config()


def row(**values):
    result = dict(ProtocolName='t1_vibe', SeriesDescription='t1_vibe', ImageType=['ORIGINAL', 'PRIMARY'],
                  ContrastBolusAgent='', MRAcquisitionType='3D', ScanningSequence='GR',
                  RepetitionTime=5, EchoTime=2, FlipAngle=12, SliceThickness=1,
                  MagneticFieldStrength=3, StudyInstanceUID='1.2.3', SeriesInstanceUID='1.2.3.4',
                  ImageOrientationPatient=[1, 0, 0, 0, 1, 0], ImagePositionPatient=[0, 0, 0],
                  FrameOfReferenceUID='1.2.5', AcquisitionDate='20261030', AcquisitionTime='120000')
    result.update(values)
    return result


def test_generic_fs_preserves_intent_without_guessing_method(cfg):
    sag = row(ProtocolName='eeT2W_TSE_sag', SeriesDescription='eeT2W_TSE_sag',
              ScanningSequence='SE', ScanOptions='FS', RepetitionTime=3000, EchoTime=60)
    for source in (sag, dict(sag, ScanOptions='', ProtocolName='t2_tse_fs')):
        attrs = fat_attributes(source, cfg)
        assert attrs['nominal_fat_signal_removed']['value'] is True
        assert attrs['fat_suppression_method']['value'] == 'UNKNOWN'
    for method, source in (
        ('STIR', dict(sag, ScanningSequence=['SE', 'IR'], InversionTime=160, MagneticFieldStrength=1.5)),
        ('SPAIR', dict(sag, ProtocolName='t2_tse_spair')),
        ('SPECTRAL', dict(sag, SpectrallySelectedSuppression='FAT')),
    ):
        attrs = fat_attributes(source, cfg)
        assert attrs['nominal_fat_signal_removed']['value'] is True
        assert attrs['fat_suppression_method']['value'] == method
    opposed = fat_attributes(dict(sag, SeriesDescription='out_phase'), cfg)
    assert opposed['nominal_fat_signal_removed']['status'] == 'conflict'
    assert fat_attributes(dict(sag, ScanOptions='OTHER'), cfg)['nominal_fat_signal_removed']['status'] == 'unknown'


def test_multiva_btfe_cor_requires_balanced_protocol_fingerprint(cfg):
    source = row(ProtocolName='eBTFE COR', SeriesDescription='eBTFE COR',
                 Manufacturer='Philips', ManufacturerModelName='Multiva',
                 MagneticFieldStrength=1.5, MRAcquisitionType='2D',
                 RepetitionTime=4.04, EchoTime=2.02, FlipAngle=90, SequenceVariant='SK',
                 ImageType=['ORIGINAL', 'PRIMARY', 'M_FFE', 'M', 'FFE'])
    examples = [source, dict(source, ProtocolName='BTFE COR', SeriesDescription='BTFE COR')]
    exceptions = [dict(source, EchoTime=3.0), dict(source, ManufacturerModelName='Achieva'),
                  dict(source, ProtocolName='BTFE_DYN'), dict(source, ScanningSequence='SE'),
                  dict(source, MRAcquisitionType='3D'), dict(source, SteadyStatePulseSequence='NONE')]
    processed = process_mri_dataframe(pd.DataFrame([*examples, *exceptions]), cfg)
    assert processed.sequenceClass.iloc[:2].eq('GRE_STEADY_STATE').all()
    assert processed.sequenceFamily.iloc[:2].eq('steady_state').all()
    assert not processed.sequenceClass.iloc[2:].eq('GRE_STEADY_STATE').any()
    assert build_semantics(processed.iloc[0], cfg)['contrast_weighting']['value'] == 'UNKNOWN'


def test_philips_dual_ffe_distinguishes_phase_without_broad_ss_override(cfg):
    base = row(ProtocolName='dual_FFE_BH', SeriesDescription='dual_FFE_BH',
               Manufacturer='Philips', ManufacturerModelName='Multiva',
               MagneticFieldStrength=1.5, MRAcquisitionType='2D', RepetitionTime=125,
               EchoTime=2.303, SequenceVariant='SS', ScanOptions='SP',
               ImageType=['ORIGINAL', 'PRIMARY', 'M_FFE', 'M', 'FFE'])
    sources = [
        base, dict(base, EchoTime=4.604),
        dict(base, EchoTime=2.302),
        dict(base, Manufacturer='Philips Medical Systems', ManufacturerModelName='Achieva', EchoTime=2.302),
        dict(base, MagneticFieldStrength=3), dict(base, EchoTime=3.3),
        dict(base, EchoTime=''), dict(base, ManufacturerModelName='Ingenia'),
        dict(base, SteadyStatePulseSequence='FREE_PRECESSION'),
        dict(base, mr_heterogeneous=True), dict(base, mr_index_status='incomplete'),
        dict(base, ImageType=['DERIVED', 'PRIMARY', 'M_FFE', 'M', 'FFE']),
        dict(base, SeriesDescription='unrelated_ffe'),
    ]
    cleaned = process_mri_dataframe(pd.DataFrame(sources), cfg)
    assert cleaned.sequenceClass.tolist()[:3] == ['T1_GRE_OUTPHASE', 'T1_GRE_INPHASE', 'T1_GRE_OUTPHASE']
    assert not cleaned.sequenceClass.iloc[3:].str.endswith(('INPHASE', 'OUTPHASE')).any()
    for source, phase in zip(sources, ['OPPOSED_PHASE', 'IN_PHASE', 'OPPOSED_PHASE']):
        attrs = build_semantics(source, cfg)
        assert attrs['contrast_weighting']['value'] == 'T1'
        assert attrs['water_fat_component']['value'] == phase
        assert attrs['water_fat_component']['status'] == 'inferred'
        assert attrs['nominal_fat_signal_removed']['value'] is False
    assert cleaned.sequenceClass.iloc[3:5].eq('T1_GRE_STEADY_STATE').all()


def test_multiva_dwi_requires_complete_geometry_matched_triplet(cfg):
    base = row(Manufacturer='Philips', ManufacturerModelName='Multiva', MRAcquisitionType='2D',
               MagneticFieldStrength=1.5, RepetitionTime=2048, EchoTime=70, EchoTrainLength=49,
               ScanningSequence='SE', SequenceVariant='SK', ScanOptions='FS', FlipAngle=90,
               ImageType=['ORIGINAL', 'PRIMARY', 'M_SE', 'M', 'SE'],
               PixelSpacing=[0.85, 0.85], SpacingBetweenSlices=4, TotalFilesInSeries=28)
    triplet = [dict(base, ProtocolName=name, SeriesDescription=name, SeriesInstanceUID=f'1.2.3.{i}')
               for i, name in enumerate(('s0', 's50', 's800'), 1)]
    clean = lambda rows: process_mri_dataframe(pd.DataFrame(rows), cfg).sequenceClass
    assert clean(triplet).tolist() == ['DWI'] * 3
    assert clean(triplet[:2]).tolist() == ['UNKNOWN'] * 2
    for conflicting in [
        dict(ImagePositionPatient=[0, 0, 5]), dict(StudyInstanceUID='1.2.8'),
        dict(InversionTime=160), dict(ManufacturerModelName='Achieva'),
        dict(SeriesInstanceUID=triplet[0]['SeriesInstanceUID']),
        dict(b_value=601), dict(PixelSpacing=None),
    ]:
        assert clean([*triplet[:2], {**triplet[-1], **conflicting}]).iloc[0] == 'UNKNOWN'


def test_knee_t2_fs_flags_review_without_changing_sequence_class(cfg):
    t2 = row(BodyPartExamined='KNEE', ProtocolName='t2_tse_fs', SeriesDescription='t2_tse_fs',
             ImageType=['ORIGINAL', 'PRIMARY', 'M'], ScanningSequence='SE', EchoTrainLength=10,
             RepetitionTime=3500, EchoTime=90, ScanOptions=['FS'])
    candidates = [
        t2,
        dict(t2, BodyPartExamined='SHOULDER'),
        dict(t2, ProtocolName='pd_tse_fs', SeriesDescription='pd_tse_fs', EchoTime=35),
        dict(t2, ProtocolName='t2_tse', SeriesDescription='t2_tse', ScanOptions=[]),
        dict(t2, BodyPartExamined=''),
    ]
    result = process_mri_dataframe(pd.DataFrame(candidates), cfg)
    assert result.sequenceClass.tolist() == ['T2_TSE', 'T2_TSE', 'PD_TSE', 'T2_TSE', 'T2_TSE']
    assert result.protocolReviewReason.tolist() == ['knee_t2_fs_atypical', '', '', '', '']
    assert build_v2_dataframe(result).protocolReviewReason.tolist() == result.protocolReviewReason.tolist()


@pytest.mark.parametrize('encoding', [list, str, lambda values: '\\'.join(values)])
def test_adc_image_type_overrides_diffusion_protocol_name(cfg, encoding):
    original = row(
        ProtocolName='dDWI_b0/800', SeriesDescription='dDWI_b0/800',
        ScanningSequence='RM', RepetitionTime=4124.4, EchoTime=62.268,
    )
    candidates = [
        dict(original, ImageType=encoding(['ORIGINAL', 'PRIMARY', 'ADC_UNSPECIFIED', 'ADC', 'UNSPECIFIED'])),
        dict(original, ImageType=encoding(['ORIGINAL', 'PRIMARY', 'ADC_UNSPECIFIED', 'M', 'DIFFUSION'])),
    ]
    result = process_mri_dataframe(pd.DataFrame(candidates), cfg)
    assert result.sequenceClass.tolist() == ['ADC', 'DWI']


@pytest.mark.parametrize('encode', [list, str, json.dumps, lambda v: '\\'.join(v),
                                    lambda v: MultiValue(str, v)])
def test_diffusion_output_not_inherited_protocol_or_representative_b(cfg, encode):
    base = row(ProtocolName='ep2d_diff', SeriesDescription='DWI b800', DiffusionBValue=800)
    examples = [
        (['DERIVED', 'PRIMARY', 'DIFFUSION', 'TRACEW'], 'DWI'),
        (['ORIGINAL', 'PRIMARY', 'DWI', 'ADC'], 'ADC'),
        (['DERIVED', 'PRIMARY', 'DIFFUSION', 'eAdC'], 'EADC'),
        (['ORIGINAL', 'PRIMARY', 'EADC_UNSPECIFIED', 'EADC', 'UNSPECIFIED'], 'EADC'),
        (['ORIGINAL', 'PRIMARY', 'ADC_UNSPECIFIED', 'M', 'DIFFUSION'], 'DWI'),
        (['DERIVED', 'PRIMARY', 'DIFFUSION', 'FA'], 'FA_MAP'),
    ]
    cleaned = process_mri_dataframe(pd.DataFrame(
        [dict(base, ImageType=encode(tokens)) for tokens, _ in examples]), cfg)
    assert cleaned.sequenceClass.tolist() == [label for _, label in examples]
    assert cleaned.sequenceFamily.tolist() == ['DWI', 'ADC', 'EADC', 'EADC', 'DWI', 'DERIVED']
    assert cleaned.apply(generate_standardized_name, axis=1).str.startswith('EADC_').sum() == 2
    view = build_v2_dataframe(cleaned)
    assert view.image_role.tolist() == ['DIFFUSION', 'QUANTITATIVE_MAP', 'QUANTITATIVE_MAP',
                                       'QUANTITATIVE_MAP', 'DIFFUSION', 'QUANTITATIVE_MAP']
    assert view.image_role_status.eq('inferred').all()
    assert cleaned.temporal_group.isna().all()


def test_diffusion_evidence_and_conflicts(cfg):
    base = row(ProtocolName='ep2d_reveal', SeriesDescription='ax', ScanningSequence='SE')
    examples = [
        dict(base, ImageType=['DERIVED', 'PRIMARY', 'DIFFUSION', 'TRACEW'], ProtocolName='ADC'),
        dict(base, ImageType=['ORIGINAL', 'PRIMARY', 'DWI'], DiffusionBValue=0),
        dict(base, ProtocolName='', AcquisitionContrast='DIFFUSION'),
        dict(base, ProtocolName='', DiffusionBValue=10),
        dict(base, SeriesDescription='eADC', DiffusionBValue=800),
        dict(base, SeriesDescription='ep2d_diff_tra_ADC'),
        dict(base, SeriesDescription='DWI b0', ProtocolName='DWI_ADC'),
        dict(base, SeriesDescription='ep2d_diff_TRACEW', ImageType=['DERIVED', 'PRIMARY']),
        dict(base, ImageType=['DERIVED', 'PRIMARY', 'DIFFUSION', 'ADC', 'EADC']),
        dict(base, SeriesDescription='ADC1', ImageType=['DERIVED', 'SECONDARY', 'DIFFUSION', 'TRACEW']),
    ]
    out = process_mri_dataframe(pd.DataFrame(examples), cfg)
    assert out.sequenceClass.tolist() == ['DWI'] * 4 + ['EADC', 'ADC', 'DWI', 'DWI', 'UNKNOWN', 'UNKNOWN']
    assert out.protocolReviewReason.tolist() == [''] * 8 + ['diffusion_output_conflict'] * 2
    v2 = build_v2_dataframe(out)
    assert v2.image_role_status.iloc[-2:].eq('conflict').all()
    assert v2.image_role.iloc[-2:].eq('CONFLICT').all()
    assert not json.loads(v2.iloc[-1].supervision_mask_json)['image_role']
    assert out.b_value.iloc[1] == 0 and pd.isna(out.b_value.iloc[0])


def test_shared_trace_adc_name_and_map_with_trace_component(cfg):
    name = 'ep2d_diff_3b_trace_ADC'
    base = row(ProtocolName=name, SeriesDescription=name, DiffusionBValue=800)
    trace = ['DERIVED', 'PRIMARY', 'DIFFUSION', 'TRACEW']
    sources = [
        dict(base, ImageType=trace),
        dict(base, ImageType=trace + ['ADC']),
        dict(base, ImageType=trace + ['EADC']),
        dict(base, ImageType=['ORIGINAL', 'PRIMARY', 'EADC_UNSPECIFIED', 'EADC']),
        dict(base, ImageType=['DERIVED', 'PRIMARY', 'DIFFUSION']),
        dict(base, SeriesDescription='eADC', ImageType=['DERIVED', 'PRIMARY', 'ADC']),
    ]
    out = process_mri_dataframe(pd.DataFrame(sources), cfg)
    assert out.sequenceClass.tolist() == ['DWI', 'ADC', 'EADC', 'EADC', 'UNKNOWN', 'UNKNOWN']
    assert out.protocolReviewReason.tolist() == [''] * 4 + ['diffusion_output_conflict'] * 2


def test_vendor_dwi_names_and_qualified_output_roles(cfg):
    names = ['sDWI', 'seDWI', 'eDWI', 'esDWI', 'msDWI', 'lsDWI', 'vDWIBS']
    candidates = [row(SeriesDescription=name + '_tra', ProtocolName=name, ScanningSequence='SE',
                      RepetitionTime=5000, EchoTime=90) for name in names]
    mc = row(SeriesDescription='DWI', ProtocolName='DWI_propeller', ImageType=['DERIVED', 'PRIMARY', 'EADC'])
    out = process_mri_dataframe(pd.DataFrame([*candidates, mc, dict(mc, SeriesInstanceUID='1.2.3.7')]), cfg)
    assert out.sequenceClass.tolist() == ['DWI'] * len(names) + ['EADC_MC'] * 2
    assert out.temporal_group.isna().all()
    assert build_v2_dataframe(out).image_role.iloc[-2:].eq('QUANTITATIVE_MAP').all()


def test_diffusion_auxiliary_and_negative_controls(cfg):
    source = row(ProtocolName='DWI', SeriesDescription='DWI', ImageType=['DERIVED', 'SECONDARY'])
    screen = dict(source, SeriesDescription='DWI_20000101_120000.123SC_view', TotalFilesInSeries=1,
                  ImagePositionPatient=None, ImageOrientationPatient=None)
    controls = [dict(source, SeriesDescription=label) for label in
                ('DWI MASK', 'ADC_ROI', 'eADC screen capture', 'DWI SEG', 'DWI 截图')]
    controls.extend([screen, dict(source, ImageType=['DERIVED', 'PRIMARY', 'ADC', 'ROI'])])
    controls.append(dict(source, SeriesDescription='ADC MIP', ImageType=['DERIVED', 'PRIMARY', 'ADC']))
    out = process_mri_dataframe(pd.DataFrame([*controls, source, dict(screen, NumberOfFrames=24)]), cfg)
    assert not out.sequenceFamily.iloc[:len(controls)].isin(['DWI', 'ADC', 'EADC']).any()
    assert out.sequenceClass.iloc[len(controls) - 1] == 'MIP'
    assert out.sequenceClass.iloc[-2:].eq('DWI').all()
    negatives = [row(ProtocolName='', SeriesDescription=label, DiffusionBValue=0) for label in
                 ('HeadCoil', 'ep2d', 'tracer', 'different', 'anatomy', 'bandwidth', 'PDWI')]
    negatives.append(row(ProtocolName='', SeriesDescription='', DiffusionBValue=float('inf')))
    negatives.append(row(ProtocolName='', SeriesDescription='', b_value=10))
    negatives.append(row(ProtocolName='', SeriesDescription='', ImageType=['DERIVED'], DiffusionBValue=800))
    assert not process_mri_dataframe(pd.DataFrame(negatives), cfg).sequenceFamily.isin(
        ['DWI', 'ADC', 'EADC']).any()


def test_dark_fluid_long_ti_is_flair_without_explicit_ir_token(cfg):
    long_ti = row(ProtocolName='t2_tse_dark-fluid_tra', SeriesDescription='t2_tse_dark-fluid_tra',
                  MRAcquisitionType='2D', ScanningSequence='SE', MagneticFieldStrength=1.5,
                  RepetitionTime=9000, EchoTime=97, InversionTime=2500, EchoTrainLength=17)
    short_ti = dict(long_ti, ProtocolName='t1_tse_dark-fluid_tra', SeriesDescription='t1_tse_dark-fluid_tra',
                    RepetitionTime=2000, EchoTime=14, InversionTime=900)
    plain_t2 = dict(long_ti, ProtocolName='t2_tse_tra', SeriesDescription='t2_tse_tra')
    description_only = dict(long_ti, ProtocolName='Brain Routine')
    result = process_mri_dataframe(pd.DataFrame([long_ti, short_ti, plain_t2, description_only]), cfg)
    assert result.sequenceClass.tolist() == ['T2_FLAIR', 'T1_TSE', 'T2_TSE', 'T2_FLAIR']


@pytest.mark.parametrize('encoding', [lambda x: x, lambda x: MultiValue(str, x), json.dumps, str,
                                            lambda x: '\\'.join(x)])
def test_multivalue_encodings_equivalent(encoding, cfg):
    tokens = ['ORIGINAL', 'PRIMARY', 'WATER']
    r = row(ProtocolName='t1_dixon', SeriesDescription='t1_dixon', ImageType=encoding(tokens))
    assert parse_multivalue(r['ImageType']) == tokens
    assert detect_fat_suppression(r, cfg)
    assert get_subtype_suffix(r, cfg) == '_WATER'
    assert build_semantics(r, cfg)['orientation']['status'] == 'known'


@pytest.mark.parametrize('token,expected,fs', [('WATER', 'WATER_ONLY', True), ('FAT', 'FAT_ONLY', False),
                                            ('INPHASE', 'IN_PHASE', False), ('OUTPHASE', 'OPPOSED_PHASE', False),
                                            ('OPP_PHASE', 'OPPOSED_PHASE', False)])
def test_dixon_four_outputs(cfg, token, expected, fs):
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName='t1_dixon', SeriesDescription='t1_dixon',
                                                ImageType=['ORIGINAL', 'PRIMARY', token])]), cfg).iloc[0]
    attrs = json.loads(r.mr_semantics_v2)['attributes']
    assert attrs['water_fat_component']['value'] == expected
    assert bool(r.isFatSuppressed) is fs
    assert attrs['fat_suppression_method']['value'] == 'UNKNOWN'
    assert attrs['fat_suppression_effect_observed']['status'] == 'unknown'
    assert ('_FAT' in r.sequenceClass) == (token == 'FAT')
    assert 'fat_suppressed' not in r.sequenceFamily if token == 'FAT' else True


@pytest.mark.parametrize('name', ['t1_fatsat', 'T1 fat sat', 't1 fat suppression', 't1_fs'])
def test_fatsat_never_fat_image(cfg, name):
    r = row(ProtocolName=name, SeriesDescription=name)
    assert detect_fat_suppression(r, cfg)
    assert get_subtype_suffix(r, cfg) == ''


def test_plain_dixon_unknown_and_water_excitation_separate(cfg):
    assert not detect_fat_suppression(row(ProtocolName='t1_dixon', SeriesDescription=''), cfg)
    attrs = fat_attributes(row(ProtocolName='water excitation', SeriesDescription=''), cfg)
    assert attrs['fat_suppression_method']['value'] == 'WATER_EXCITATION'
    assert attrs['water_fat_component']['status'] == 'unknown'


def test_structured_name_conflict_explicit(cfg):
    r = row(ProtocolName='t1_water', SeriesDescription='', ImageType='ORIGINAL\\PRIMARY\\FAT')
    attrs = fat_attributes(r, cfg)
    assert attrs['water_fat_component']['status'] == 'conflict'
    assert len(attrs['water_fat_component']['evidence']) == 2
    assert get_subtype_suffix(r, cfg) == ''
    assert not detect_fat_suppression(r, cfg)


@pytest.mark.parametrize('agent', ['', ' ', None, np.nan, 'none', 'null', '<NA>', 'no'])
def test_empty_agent_never_enhanced(agent, cfg):
    # Even an old user config cannot reenable the unsafe T1 override.
    cfg['post_processing']['contrast_enhancement_override']['enabled'] = True
    r = process_mri_dataframe(pd.DataFrame([row(ContrastBolusAgent=agent)]), cfg).iloc[0]
    assert not r.isContrastEnhanced
    assert r.dynamicPhase == 'UNKNOWN'


@pytest.mark.parametrize('name', ['precontrast', 'noncontrast', 'pre contrast', 'unenhanced', '增强前', '平扫', 'dyn'])
def test_pre_names_and_dyn_not_post(cfg, name):
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName='t1_'+name, SeriesDescription='',
                                               ContrastBolusAgent='Gadovist')]), cfg).iloc[0]
    assert not r.isContrastEnhanced
    assert r.dynamicPhase == ('UNKNOWN' if name == 'dyn' else 'PRE')


def test_agent_record_does_not_establish_administration(cfg):
    attrs = contrast_attributes(row(ContrastBolusAgent='Gadovist'))
    assert attrs['contrast_agent_recorded']['value'] is True
    assert attrs['contrast_administration_state']['status'] == 'unknown'
    assert attrs['enhancement_observed']['status'] == 'unknown'


def test_pre_never_silently_overwritten(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(dynamicPhase='PRE', ContrastBolusAgent='Gadovist')]), cfg).iloc[0]
    assert r.dynamicPhase == 'PRE'
    assert not r.isContrastEnhanced
    r = process_mri_dataframe(pd.DataFrame([row(dynamicPhase='PRE', ProtocolName='t1_post',
                                               ContrastBolusAgent='Gadovist')]), cfg).iloc[0]
    assert r.dynamicPhase == 'CONFLICT'
    assert not r.isContrastEnhanced


def test_frame_administration_and_actual_enhancement_separate(cfg):
    attrs = contrast_attributes(row(ContrastBolusAgentAdministered='YES'))
    assert attrs['contrast_administration_state']['value'] == 'POST'
    assert attrs['contrast_administration_state']['status'] == 'known'
    assert attrs['enhancement_observed']['status'] == 'unknown'
    attrs = contrast_attributes(row(ProtocolName='precontrast', ContrastBolusAgentAdministered='YES'))
    assert attrs['contrast_administration_state']['status'] == 'conflict'


def test_repeats_not_pre_post_and_times_cross_midnight(cfg):
    rows = [row(AcquisitionDate='20261030', AcquisitionTime='235900'),
            row(SeriesInstanceUID='1.2.3.5', AcquisitionDate='20261031', AcquisitionTime='000100')]
    r = process_mri_dataframe(pd.DataFrame(rows), cfg)
    assert r.temporal_group.nunique() == 1
    assert r.temporal_index.tolist() == [0, 1]
    assert not r.isContrastEnhanced.any()
    assert r.dynamicPhase.tolist() == ['UNKNOWN', 'UNKNOWN']
    assert json.loads(r.iloc[0].temporal_evidence)['registration'] == 'unverified'


@pytest.mark.parametrize('changes', [dict(ImagePositionPatient=''), dict(RepetitionTime=None),
                                     dict(ImageOrientationPatient=[0, 0, 0, 0, 0, 0])])
def test_missing_geometry_never_matches_missing(cfg, changes):
    rows = [row(**changes), row(SeriesInstanceUID='1.2.3.5', **changes)]
    r = process_mri_dataframe(pd.DataFrame(rows), cfg)
    assert r.temporal_group.isna().all()


def test_frame_uid_and_duplicate_series_protect_groups(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(), row(FrameOfReferenceUID='other', SeriesInstanceUID='other')]), cfg)
    assert r.temporal_group.isna().all()
    r = process_mri_dataframe(pd.DataFrame([row(), row()]), cfg)
    assert r.temporal_group.isna().all()


def test_time_ties_do_not_get_invented_indices(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(), row(SeriesInstanceUID='other')]), cfg)
    assert r.temporal_group.notna().all()
    assert r.temporal_index.isna().all()


def test_stir_threshold_shared_and_ir_required(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName='anonymous', SeriesDescription='anonymous',
                                               ScanningSequence=['SE', 'IR'], InversionTime=280)]), cfg).iloc[0]
    assert r.sequenceClass == 'T2_STIR'
    assert r.isFatSuppressed
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName='anonymous', SeriesDescription='anonymous',
                                               ScanningSequence='GR', InversionTime=280)]), cfg).iloc[0]
    assert r.sequenceClass != 'T2_STIR'
    assert not r.isFatSuppressed


def test_structured_weighting_precedes_tr_te(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName='anonymous', SeriesDescription='',
                                               EchoPulseSequence='SPIN', ScanningSequence='SE',
                                               AcquisitionContrast='T2')]), cfg).iloc[0]
    assert r.sequenceClass == 'T2_SE'
    assert json.loads(r.mr_semantics_v2)['attributes']['contrast_weighting']['status'] == 'known'


def test_localizer_and_empty_description_do_not_erase_v2(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName='scout', SeriesDescription='')]), cfg)
    v2 = build_v2_dataframe(r).iloc[0]
    assert v2.image_role == 'LOCALIZER'
    assert v2.eligible_for_diagnostic_training == False
    assert v2.eligible_for_anatomical_localization == 'UNKNOWN'
    assert v2.orientation_status == 'known'


def test_secondary_is_not_derived_and_phase_not_opposed(cfg):
    attrs = build_semantics(row(ImageType=['ORIGINAL', 'SECONDARY', 'P', 'OUTPHASE']), cfg)
    assert attrs['is_secondary']['value'] is True
    assert attrs['is_derived']['value'] is False
    assert attrs['complex_signal_component']['value'] == 'PHASE'
    assert attrs['water_fat_component']['value'] == 'OPPOSED_PHASE'


def test_evidence_and_mask_roundtrip(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(ImageType=['ORIGINAL', 'PRIMARY', 'FAT'])]), cfg).iloc[0]
    obj = json.loads(r.mr_semantics_v2)
    assert obj['supervision_mask']['water_fat_component'] is True
    assert obj['supervision_mask']['enhancement_observed'] is False
    for f in obj['attributes'].values():
        assert {'value', 'status', 'evidence', 'rule_id', 'rule_version'} <= f.keys()
    assert '_C+' not in generate_standardized_name(r)


def dicom_file(tmp_path, name, series_uid=None):
    meta = FileMetaDataset()
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds = FileDataset(None, {}, file_meta=meta, preamble=b'\0'*128)
    ds.SOPClassUID = EnhancedMRImageStorage
    ds.SOPInstanceUID = generate_uid()
    ds.SeriesInstanceUID = series_uid or generate_uid()
    ds.StudyInstanceUID = generate_uid()
    ds.Modality = 'MR'
    ds.ProtocolName = ds.SeriesDescription = 'diffusion'
    ds.EchoTime = 10
    ds.DiffusionBValue = 0
    return ds, tmp_path / name


def test_mixed_classic_echo_b_preserves_membership(tmp_path):
    uid = generate_uid()
    paths = []
    for i, (te, b) in enumerate([(10, 0), (10, 1000), (20, 1000)]):
        ds, path = dicom_file(tmp_path, str(i)+'.dcm', uid)
        ds.EchoTime, ds.DiffusionBValue = te, b
        ds.save_as(path)
        paths.append(str(path))
    result = build_mr_frame_index(paths)
    assert result['status'] == 'complete'
    assert result['echo_times'] == [10, 20]
    assert result['b_values'] == [0, 1000]
    assert result['heterogeneous']
    assert len(result['candidate_volumes']) == 3
    assert {g['members'][0]['file'] for g in result['candidate_volumes']} == {'0.dcm', '1.dcm', '2.dcm'}
    assert result['output_volume_mapping_status'] == 'UNVERIFIED'


def test_enhanced_shared_perframe_precedence(tmp_path):
    ds, path = dicom_file(tmp_path, 'enhanced.dcm')
    ds.NumberOfFrames = 2
    shared = Dataset()
    echo = Dataset(); echo.EffectiveEchoTime = 40
    shared.MREchoSequence = Sequence([echo])
    ds.SharedFunctionalGroupsSequence = Sequence([shared])
    frames = []
    for i, b in enumerate([0, 800]):
        frame = Dataset()
        diff = Dataset(); diff.DiffusionBValue = b
        gradient = Dataset(); gradient.DiffusionGradientOrientation = [1, 0, 0]
        diff.DiffusionGradientDirectionSequence = Sequence([gradient])
        frame.MRDiffusionSequence = Sequence([diff])
        content = Dataset(); content.TemporalPositionIndex = i + 1
        frame.FrameContentSequence = Sequence([content])
        frames.append(frame)
    ds.PerFrameFunctionalGroupsSequence = Sequence(frames)
    ds.save_as(path)
    rep = representative_metadata(ds)
    assert rep['EchoTime'] == 40
    assert rep['b_value'] == 0
    assert 'PerFrame' in json.loads(rep['mr_metadata_sources'])['b_value']
    result = build_mr_frame_index([str(path)])
    assert result['echo_times'] == [40]
    assert result['b_values'] == [0, 800]
    assert [g['members'][0]['frame'] for g in result['candidate_volumes']] == [1, 2]
    assert result['candidate_volumes'][0]['attributes']['DiffusionGradientOrientation'] == [1, 0, 0]


def test_index_incomplete_is_not_silently_complete(tmp_path):
    ds, path = dicom_file(tmp_path, 'ok.dcm')
    ds.save_as(path)
    result = build_mr_frame_index([str(path), str(tmp_path/'missing')])
    assert result['status'] == 'incomplete'
    assert len(result['errors']) == 1


def test_index_opt_in_and_heterogeneous_mask(tmp_path, monkeypatch, cfg):
    records = [row()]
    monkeypatch.delenv('MR_FRAME_INDEX_ENABLED', raising=False)
    attach_mr_index(records, ['missing'], str(tmp_path))
    assert 'mr_index_status' not in records[0]
    monkeypatch.setenv('MR_FRAME_INDEX_ENABLED', '1')
    attach_mr_index(records, ['missing'], str(tmp_path))
    assert records[0]['mr_index_status'] == 'incomplete'
    assert (tmp_path/'mr_frame_index.json').exists()
    r = process_mri_dataframe(pd.DataFrame([row(mr_heterogeneous=True)]), cfg).iloc[0]
    assert not any(json.loads(r.mr_semantics_v2)['supervision_mask'].values())


def test_result_cache_includes_semantics_and_index_setting(monkeypatch):
    from src.utils.cache import _compute_param_hash
    from src.core import mr_semantics
    monkeypatch.delenv('MR_FRAME_INDEX_ENABLED', raising=False)
    before = _compute_param_hash('synthetic', {})
    monkeypatch.setenv('MR_FRAME_INDEX_ENABLED', '1')
    assert _compute_param_hash('synthetic', {}) != before
    monkeypatch.delenv('MR_FRAME_INDEX_ENABLED')
    monkeypatch.setattr(mr_semantics, 'RULE_VERSION', 'future-rule-version')
    assert _compute_param_hash('synthetic', {}) != before


def test_rule_config_changes_fingerprint(tmp_path):
    from src.core.mr_semantics import rules_fingerprint
    config = tmp_path/'rules.json'
    config.write_text('{}')
    first = rules_fingerprint(config)
    config.write_text('{"changed":true}')
    assert rules_fingerprint(config) != first


def test_excel_export_writes_parallel_v2_sheet(tmp_path):
    from src.client.unified import DICOMDownloadClient
    client = DICOMDownloadClient.__new__(DICOMDownloadClient)
    client.progress_callback = None
    path = tmp_path/'mr.xlsx'
    df = pd.DataFrame([dict(row(), Modality='MR')])
    df.to_excel(path, sheet_name='DICOM_Metadata', index=False)
    client._append_mr_cleaned_sheet(df, str(path))
    with pd.ExcelFile(path) as book:
        assert {'DICOM_Metadata', 'MR_Cleaned', 'MR_Cleaned_v2'} <= set(book.sheet_names)
        legacy = pd.read_excel(book, 'MR_Cleaned')
        v2 = pd.read_excel(book, 'MR_Cleaned_v2')
    assert 'mr_semantics_v2' not in legacy
    attrs = json.loads(v2.iloc[0].attribute_evidence_json)
    assert attrs['enhancement_observed']['status'] == 'unknown'
    assert v2.iloc[0].contrast_administration_state == 'UNKNOWN'


def test_cache_retains_index_after_dicom_deletion(tmp_path, monkeypatch):
    from src.client.unified import DICOMDownloadClient
    from src.core.metadata import extract_dicom_metadata
    client = DICOMDownloadClient.__new__(DICOMDownloadClient)
    client.progress_callback = None
    client.modality_keywords = {'MR': json.loads((Path(__file__).parents[1]/'dicom_tags/mr.json').read_text())}
    folder = tmp_path/'series'; folder.mkdir()
    paths = []
    series_uid = generate_uid()
    for i, b in enumerate([0, 1000]):
        ds, path = dicom_file(folder, str(i)+'.dcm', series_uid)
        ds.DiffusionBValue = b
        ds.save_as(path)
        paths.append(str(path))
    monkeypatch.setenv('MR_FRAME_INDEX_ENABLED', '1')
    client._cache_metadata_for_series(str(folder), 'series', paths, 'MR')
    cache_path = folder/'dicom_metadata_cache.json'
    cache = json.loads(cache_path.read_text())
    assert cache['records'][0]['b_values'] == '[0.0, 1000.0]'
    for path in paths:
        Path(path).unlink()
    out = tmp_path/'cached.xlsx'
    result = extract_dicom_metadata(str(tmp_path), str(out), client.get_keywords,
        lambda _: ([], None), lambda *a, **k: 0, lambda *a: {'low_quality': 0},
        client._append_mr_cleaned_sheet)
    assert result == str(out)
    v2 = pd.read_excel(out, 'MR_Cleaned_v2')
    assert v2.iloc[0].b_values == '[0.0, 1000.0]'
    assert v2.iloc[0].mr_heterogeneous
    assert not any(json.loads(v2.iloc[0].supervision_mask_json).values())
    assert json.loads((folder/'mr_frame_index.json').read_text())['frame_count'] == 2


def test_direct_metadata_extracts_standard_b_and_sources(tmp_path, monkeypatch):
    from src.client.unified import DICOMDownloadClient
    from src.core.metadata import extract_dicom_metadata
    client = DICOMDownloadClient.__new__(DICOMDownloadClient)
    client.progress_callback = None
    client.modality_keywords = {'MR': json.loads((Path(__file__).parents[1]/'dicom_tags/mr.json').read_text())}
    folder = tmp_path/'series'; folder.mkdir()
    ds, path = dicom_file(folder, 'single.dcm')
    ds.DiffusionBValue = 800
    ds.ImageType = ['ORIGINAL', 'PRIMARY', 'WATER']
    ds.save_as(path)
    monkeypatch.delenv('MR_FRAME_INDEX_ENABLED', raising=False)
    out = tmp_path/'direct.xlsx'
    result = extract_dicom_metadata(str(tmp_path), str(out), client.get_keywords,
        lambda _: ([], None), lambda *a, **k: 0, lambda *a: {'low_quality': 0}, client._append_mr_cleaned_sheet)
    assert result == str(out)
    raw = pd.read_excel(out, 'DICOM_Metadata').iloc[0]
    assert raw.b_value == 800
    assert json.loads(raw.mr_metadata_sources)['b_value'] == 'DiffusionBValue'
    v2 = pd.read_excel(out, 'MR_Cleaned_v2').iloc[0]
    assert v2.water_fat_component == 'WATER_ONLY'
    assert not (folder/'mr_frame_index.json').exists()


def test_empty_dataframe_supported(cfg):
    assert process_mri_dataframe(pd.DataFrame(), cfg).empty


def test_partial_datetime_not_treated_as_full_time():
    assert acquisition_time({'AcquisitionDateTime': '202610'})[0] is None
    assert acquisition_time({'SeriesTime': '1234'})[0] is None
    assert acquisition_time({'SeriesTime': 100})[0] == ('TM', 60)


def test_standard_diffusion_b_dataframe_alias(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName='anonymous', SeriesDescription='',
                                               DiffusionBValue=1000)]), cfg).iloc[0]
    assert r.sequenceClass == 'DWI'
    assert r.b_value == 1000


@pytest.mark.parametrize('phrase', ['no contrast', 'not enhanced', '未增强', '非增强'])
def test_negative_enhancement_phrases_stay_pre(cfg, phrase):
    r = process_mri_dataframe(pd.DataFrame([row(ProtocolName=phrase, SeriesDescription=phrase)]), cfg).iloc[0]
    assert r.dynamicPhase == 'PRE'
    assert not r.isContrastEnhanced
    assert '_C+' not in generate_standardized_name(r)


def test_single_letter_components_require_dixon_context(cfg):
    for name, expected in [('t1_ax_w', 'UNKNOWN'), ('t1_ax_f', 'UNKNOWN')]:
        assert water_fat_component(row(ProtocolName=name, SeriesDescription=name))['value'] == expected
    for name, expected in [('t1_dixon_w', 'WATER_ONLY'), ('t1_dixon_f', 'FAT_ONLY'),
                           ('t1_dixon_opp', 'OPPOSED_PHASE')]:
        assert water_fat_component(row(ProtocolName=name, SeriesDescription=name))['value'] == expected


def test_dixon_component_family_mapping(cfg):
    cases = [
        ('T1_GRE_SPOILED_FAT', 'T1_fat_only'),
        ('T1_GRE_SPOILED_WATER', 'T1_fat_suppressed'),
        ('T1_GRE_SPOILED_INPHASE', 'T1_in_phase'),
        ('T1_GRE_SPOILED_OUTPHASE', 'T1_out_phase'),
        ('T2_TSE_WATER', 'T2_fat_suppressed'),
        ('T2_GRE', 'T2_anatomic'),
        ('T2_GRE_SPOILED', 'T2_anatomic'),
        ('T2_GRE_STEADY_STATE', 'T2_anatomic'),
        ('PD_UNKNOWN', 'PD'),
    ]
    for sequence_class, expected in cases:
        r = row(ProtocolName='t1_vibe_dixon', SeriesDescription='t1_vibe_dixon')
        r['sequenceClass'] = sequence_class
        from src.core.mr_clean import _get_sequence_family
        assert _get_sequence_family(sequence_class, cfg) == expected


def test_derived_boolean_matches_refined_type(cfg):
    for description in ['motion curve', 'report', 'efilm']:
        r = process_mri_dataframe(pd.DataFrame([row(SeriesDescription=description)]), cfg).iloc[0]
        assert r.refinedImageType == 'DERIVED'
        assert r.isDerivedImage


def test_failed_cleanup_preserves_frame_index_sidecar(tmp_path):
    from src.client.unified import _drop_failed_series_files
    series = tmp_path / 'bad'
    series.mkdir()
    (series / 'dicom_metadata_cache.json').write_text('{}')
    (series / 'mr_frame_index.json').write_text('{}')
    (series / 'partial.nii.gz').write_bytes(b'synthetic')
    _drop_failed_series_files({'bad': {'path': str(series)}}, {'bad': 'synthetic'})
    assert (series / 'dicom_metadata_cache.json').is_file()
    assert (series / 'mr_frame_index.json').is_file()
    assert not (series / 'partial.nii.gz').exists()


@pytest.mark.parametrize('component,expected', [(None, None), ('TRACEW', 'DWI'), ('ADC', 'ADC'), ('EADC', 'EADC')])
def test_rename_updates_all_three_sheets(tmp_path, component, expected):
    from src.client.unified import DICOMDownloadClient
    organized = tmp_path / 'organized'
    old = organized / 'old'
    old.mkdir(parents=True)
    excel = tmp_path / 'metadata.xlsx'
    item = row(Modality='MR', SeriesFolder='old', SeriesNumber=1)
    if component:
        item.update(ProtocolName='ep2d_diff', SeriesDescription='DWI',
                    ImageType=['DERIVED', 'PRIMARY', 'DIFFUSION', component])
    pd.DataFrame([item]).to_excel(excel, sheet_name='DICOM_Metadata', index=False)
    client = DICOMDownloadClient.__new__(DICOMDownloadClient)
    client.progress_callback = None

    mapping = client.rename_mr_series_folders(str(organized), str(excel))

    assert mapping
    new_folder = mapping['old']
    assert (organized / new_folder).is_dir()
    with pd.ExcelFile(excel) as book:
        for sheet in ['DICOM_Metadata', 'MR_Cleaned', 'MR_Cleaned_v2']:
            result = pd.read_excel(book, sheet).iloc[0]
            assert result.SeriesFolder == new_folder
            if expected and sheet != 'DICOM_Metadata':
                assert result.sequenceClass == result.sequenceFamily == expected
                assert new_folder.startswith('001_' + expected + '_')


def test_custom_propagated_phase_is_not_overwritten(cfg):
    cfg['propagate']['enabled'] = True
    cfg['propagate']['propagated_phase'] = 'CUSTOM_DELAYED'
    rows = [row(dynamicPhase='POST', AcquisitionDate='20261030', AcquisitionTime='120000'),
            row(SeriesInstanceUID='1.2.3.9', dynamicPhase='UNKNOWN', AcquisitionDate='20261030', AcquisitionTime='120100')]
    result = process_mri_dataframe(pd.DataFrame(rows), cfg)
    r = result.iloc[1]
    assert r.dynamicPhase == 'CUSTOM_DELAYED'
    assert r.contrast_administration_state == 'POST'
    assert r.isContrastEnhanced
    attrs = json.loads(r.mr_semantics_v2)['attributes']['contrast_administration_state']
    assert attrs['value'] == 'POST' and attrs['status'] == 'inferred'
    assert attrs['evidence'][0]['field'] == 'contrast_propagation_evidence'
    evidence = json.loads(r.contrast_propagation_evidence)
    assert evidence['source_series_instance_uid'] == '1.2.3.4'
    assert build_v2_dataframe(result).iloc[1].contrast_administration_state == 'POST'


def test_negative_agent_record_blocks_propagation(cfg):
    cfg['propagate']['enabled'] = True
    rows = [row(dynamicPhase='POST'),
            row(SeriesInstanceUID='1.2.3.9', dynamicPhase='UNKNOWN',
                AcquisitionTime='120100', ContrastBolusAgent='no')]
    r = process_mri_dataframe(pd.DataFrame(rows), cfg).iloc[1]
    assert r.dynamicPhase == 'UNKNOWN'
    assert r.contrast_administration_state == 'UNKNOWN'
    assert not r.isContrastEnhanced
    attrs = json.loads(r.mr_semantics_v2)['attributes']['contrast_administration_state']
    assert attrs['value'] == 'UNKNOWN' and attrs['status'] == 'unknown'


def test_derived_source_and_inferred_role_are_distinct(cfg):
    r = process_mri_dataframe(pd.DataFrame([row(SeriesDescription='motion curve')]), cfg).iloc[0]
    record = json.loads(r.mr_semantics_v2)
    assert r.refinedImageType == 'DERIVED' and r.isDerivedImage
    assert record['attributes']['is_derived']['value'] is False
    assert record['attributes']['inferred_derived']['value'] is True
    assert record['attributes']['inferred_derived']['status'] == 'inferred'
    assert not record['supervision_mask']['is_derived']
    assert not record['supervision_mask']['inferred_derived']


def test_rename_partial_failure_updates_only_successful(tmp_path, monkeypatch):
    from src.client.unified import DICOMDownloadClient
    organized = tmp_path / 'organized'
    (organized / 'a').mkdir(parents=True)
    (organized / 'b').mkdir()
    excel = tmp_path / 'metadata.xlsx'
    pd.DataFrame([row(Modality='MR', SeriesFolder='a', SeriesNumber=1),
                  row(Modality='MR', SeriesFolder='b', SeriesNumber=2,
                      SeriesInstanceUID='1.2.3.9')]).to_excel(
        excel, sheet_name='DICOM_Metadata', index=False)
    client = DICOMDownloadClient.__new__(DICOMDownloadClient)
    client.progress_callback = None
    import os
    original_move = os.rename

    def fail_b(src, dst):
        if Path(src).name == 'b':
            raise PermissionError('synthetic file lock')
        return original_move(src, dst)

    monkeypatch.setattr(os, 'rename', fail_b)
    mapping = client.rename_mr_series_folders(str(organized), str(excel))

    assert set(mapping) == {'a'}
    assert (organized / mapping['a']).is_dir() and (organized / 'b').is_dir()
    with pd.ExcelFile(excel) as book:
        for sheet in ['DICOM_Metadata', 'MR_Cleaned', 'MR_Cleaned_v2']:
            folders = pd.read_excel(book, sheet).SeriesFolder.tolist()
            assert folders == [mapping['a'], 'b']
            assert all((organized / folder).is_dir() for folder in folders)


@pytest.mark.parametrize('scenario', ['all_failed', 'target_exists', 'source_missing'])
def test_unsuccessful_rename_preserves_old_folder(tmp_path, monkeypatch, scenario):
    from src.client.unified import DICOMDownloadClient
    organized = tmp_path / 'organized'
    organized.mkdir()
    if scenario != 'source_missing':
        (organized / 'old').mkdir()
    excel = tmp_path / 'metadata.xlsx'
    pd.DataFrame([row(Modality='MR', SeriesFolder='old', SeriesNumber=1)]).to_excel(
        excel, sheet_name='DICOM_Metadata', index=False)
    client = DICOMDownloadClient.__new__(DICOMDownloadClient)
    client.progress_callback = None
    if scenario == 'all_failed':
        import os
        monkeypatch.setattr(os, 'rename', lambda *args: (_ for _ in ()).throw(PermissionError('locked')))
    elif scenario == 'target_exists':
        import os
        original_exists = os.path.exists
        target = organized / '001_T1_GRE_AX_3D'

        def target_appears(path):
            # An existing directory at planning time gets a unique suffix.
            # Simulate a collision after planning, before the actual rename.
            if Path(path) == target:
                target.mkdir(exist_ok=True)
            return original_exists(path)

        monkeypatch.setattr(os.path, 'exists', target_appears)

    assert client.rename_mr_series_folders(str(organized), str(excel)) == {}
    assert pd.read_excel(excel, sheet_name='DICOM_Metadata').iloc[0].SeriesFolder == 'old'
    if scenario != 'source_missing':
        assert (organized / 'old').is_dir()


def test_direct_metadata_index_uses_cpu_offload(tmp_path, monkeypatch):
    from src.core import metadata as metadata_module
    from src.client.unified import DICOMDownloadClient
    client = DICOMDownloadClient.__new__(DICOMDownloadClient)
    client.progress_callback = None
    client.modality_keywords = {'MR': json.loads((Path(__file__).parents[1]/'dicom_tags/mr.json').read_text())}
    folder = tmp_path/'series'; folder.mkdir()
    ds, path = dicom_file(folder, 'single.dcm')
    ds.save_as(path)
    calls = []
    monkeypatch.setattr(metadata_module, 'run_cpu_bound', lambda func, *args: calls.append(func.__name__) or func(*args))
    out = tmp_path/'direct.xlsx'
    result = metadata_module.extract_dicom_metadata(str(tmp_path), str(out), client.get_keywords,
        lambda _: ([], None), lambda *a, **k: 0, lambda *a: {'low_quality': 0}, client._append_mr_cleaned_sheet)
    assert result == str(out)
    assert 'attach_mr_index' in calls


def test_dce_source_phase_order_is_independent_of_file_and_reconstruction_order(cfg):
    rows = []
    for phase, series in [(4,15),(1,9),(5,17),(2,13),(3,14)]:
        evidence = {'phases':[{'acquisition_numbers':[str(phase+1)],
                    'clock':['DT', 100+phase*60], 'grid_sha256':'same-grid'}]}
        rows.append(row(Manufacturer='SIEMENS', SeriesDescription='t1_fl3d_tra_dynaVIEWS_spair_1+5_SUB',
                        SeriesNumber=series,SeriesInstanceUID='1.2.3.'+str(series),
                        dce_source_evidence=json.dumps(evidence)))
    result=process_mri_dataframe(pd.DataFrame(rows),cfg)
    assert result.dce_phase_index.tolist()==[4,1,5,2,3]
    assert set(result.dce_order_status)=={'source_ordered'}
    assert all(json.loads(v)['declared_phase_set_complete'] for v in result.dce_order_evidence)
    assert build_v2_dataframe(result).dce_phase_index.tolist()==[4,1,5,2,3]
    rows[0]['dce_source_evidence']=json.dumps({'phases':[{'acquisition_numbers':['5'],
                                            'clock':['DT', 1], 'grid_sha256':'same-grid'}]})
    conflict=process_mri_dataframe(pd.DataFrame(rows),cfg)
    assert conflict.dce_phase_index.isna().all()
    assert set(conflict.dce_order_status)=={'conflict'}


def test_philips_sdyn_phase_labels_do_not_inherit_reset_dicom_temporal_id(cfg):
    rows=[row(Manufacturer='Philips Medical Systems',SeriesDescription=f'sdyn_{i}',
              SeriesInstanceUID=f'1.2.3.{i}',TemporalPositionIdentifier=1) for i in [7,2,3,4,5,6]]
    result=process_mri_dataframe(pd.DataFrame(rows),cfg)
    assert result.dce_phase_index.tolist()==[6,1,2,3,4,5]
    assert set(result.dce_role)=={'subtraction'}
    assert set(result.sequenceClass)=={'SUBTRACTION'}
