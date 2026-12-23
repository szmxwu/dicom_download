# -*- coding: utf-8 -*-
"""
MRI 数据清洗与智能分类模块

提供 MRI 序列的数据清洗、特征提取、序列分类和动态增强分析功能。

主要功能：
- 原子特征提取（方位、维度、脂肪抑制等）
- 硬件特征标准化（场强、厂商、型号）
- 序列智能分类（T1/T2/FLAIR/DWI 等）
- 动态增强时相分析
"""

from typing import Optional, Dict
from functools import lru_cache

import pandas as pd
import numpy as np
import ast
import os
import json
import re
import warnings
from time import time
from .mr_semantics import (parse_multivalue, fat_attributes, water_fat_component,
                           contrast_attributes, is_stir_candidate, field_thresholds,
                           acquisition_time, text_value, number, v2_record, build_semantics,
                           philips_dual_ffe_phase, dce_series_role, RULE_VERSION)
# 忽略Pandas在进行apply操作时可能产生的性能警告
warnings.simplefilter(action='ignore', category=pd.errors.PerformanceWarning)


# 默认配置文件路径（相对于项目根目录）
DEFAULT_CONFIG_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
    'mr_clean_config.json'
)


def load_mr_clean_config(config_path: Optional[str] = None) -> Dict:
    """
    加载 MR_clean 规则配置

    从 JSON 文件加载规则配置，包括关键词、阈值、正则表达式等。

    Args:
        config_path: 配置文件路径，默认使用 mr_clean_config.json

    Returns:
        dict: 配置字典
    """
    path = config_path or DEFAULT_CONFIG_PATH
    with open(path, 'r', encoding='utf-8') as f:
        return json.load(f)


def _get_cfg(cfg: Optional[Dict], config_path: Optional[str] = None) -> Dict:
    return cfg if cfg is not None else load_mr_clean_config(config_path)

# ==============================================================================
# Part 1: 辅助函数 (Helper Functions)
# ==============================================================================


def safe_to_numeric(value):
    """
    安全地将输入值转换为浮点数。

    如果转换失败（例如，值为空或非数值字符串），则返回np.nan，
    这比返回0能更清晰地表示数据缺失或无效。

    Args:
        value: 需要转换的任意值。

    Returns:
        float or np.nan: 转换后的浮点数或np.nan。
    """
    try:
        # 首先尝试转换为float，可以处理整数和浮点数形式的字符串
        return float(value)
    except (ValueError, TypeError):
        # 如果转换失败，返回NaN
        return np.nan


def get_orientation(row, cfg: dict, iop_col='ImageOrientationPatient', fallback_col='protocolName_lower'):
    """
    通过物理参数计算或从协议名回退来获取扫描方位。

    优先通过DICOM标签ImageOrientationPatient(IOP)计算法向量来确定方位。
    此方法能够精确区分轴位(AX)，矢状位(SAG)，冠状位(COR)，并能识别斜位(OBL)。
    当IOP数据无效或缺失时，则从协议名称中搜索关键词作为备用方案。

    Args:
        row (pd.Series): DataFrame的一行。
        iop_col (str): 包含IOP数据的列名。
        fallback_col (str): 用于关键词搜索的回退列名。

    Returns:
        str: 标准化的方位名称 ('AX', 'SAG', 'COR', 'OBL', 'UNKNOWN')。
    """
    orientation_cfg = cfg.get('orientation', {})
    oblique_ratio = float(orientation_cfg.get('oblique_dominance_ratio', 0.9))
    vals = [number(v) for v in parse_multivalue(row.get(iop_col))]
    if len(vals) == 6 and all(v is not None for v in vals):
        a, b = np.array(vals[:3]), np.array(vals[3:])
        if abs(np.linalg.norm(a) - 1) < .01 and abs(np.linalg.norm(b) - 1) < .01 and abs(a @ b) < .01:
            normal = np.cross(a, b)
            if np.max(np.abs(normal)) ** 2 < oblique_ratio * np.sum(normal ** 2):
                return 'OBL'
            return ('SAG', 'COR', 'AX')[np.argmax(np.abs(normal))]

    # 2. 回退逻辑：从协议名搜索
    protocol_name = str(row.get(fallback_col, '')).lower()

    fallback_keywords = orientation_cfg.get('fallback_keywords', {})
    for orientation, keywords in fallback_keywords.items():
        if any(k in protocol_name for k in keywords):
            return str(orientation)

    return 'UNKNOWN'


def detect_fat_suppression(row, cfg: dict):
    """
    兼容布尔视图：名义脂肪去除为真时返回 True，未知/冲突返回 False。

    FS 支持名义压脂，具体脉冲方法由独立证据判定。真实压脂效果由图像质控验证。

    Args:
        row (pd.Series): DataFrame的一行数据。

    Returns:
        bool: 如果是脂肪抑制序列，则返回True，否则返回False。
    """
    nominal = fat_attributes(row, cfg)['nominal_fat_signal_removed']
    # Compatibility bool only; UNKNOWN/CONFLICT remain explicit in V2.
    return nominal['value'] is True


def protocol_review_reason(row, cfg: dict) -> str:
    """Flag atypical combinations against the local routine protocol."""
    if row.get('sequenceClass') == 'UNKNOWN' and _diffusion_output(row, cfg) == 'UNKNOWN':
        return 'diffusion_output_conflict'
    policy = cfg.get("classification", {}).get("knee_t2_fs_review", {})
    if text_value(row.get("BodyPartExamined")).upper() not in policy.get("body_parts", ()):
        return ""
    if row.get("refinedImageType") != "ORIGINAL" or text_value(row.get("isFatSuppressed")).lower() != "true":
        return ""
    sequence = text_value(row.get("sequenceClass"))
    if any(sequence == label or sequence.startswith(label + "_") for label in policy.get("sequence_classes", ())):
        return "knee_t2_fs_atypical"
    return ""


# ==============================================================================
# Part 1b: 行级过滤 (Row-level Filtering)
# ==============================================================================


def _is_excluded_row(row, cfg: dict) -> bool:
    """
    检查一行是否应被排除（空元数据、ExamCard、派生图等）。

    被排除的行将标记为 EXCLUDED 而非 UNKNOWN，避免污染分类统计。

    Args:
        row: DataFrame 的一行 (pd.Series)
        cfg: 完整配置字典

    Returns:
        bool: 如果该行应被排除则返回 True
    """
    exc_cfg = cfg.get('excluded_patterns', {})

    # 空 SeriesDescription
    if exc_cfg.get('empty_series_description', False):
        series_desc = str(row.get('SeriesDescription', '')).strip()
        if not series_desc or series_desc.lower() == 'nan':
            return True

    # ExamCard 等非诊断序列
    exam_keywords = [str(x).lower() for x in exc_cfg.get('exam_card_keywords', ['examcard', 'exam_card'])]
    protocol_lower = str(row.get('protocolName_lower', '')).lower()
    series_desc_lower = str(row.get('SeriesDescription', '')).lower()
    if any(k in protocol_lower or k in series_desc_lower for k in exam_keywords):
        return True

    # 派生图 / 屏幕保存等
    screen_save_keywords = [str(x).lower() for x in exc_cfg.get('derived_screen_save_keywords',
                                                                  ['screen save', 'processed images',
                                                                   'filming', 'inline_vf_results'])]
    if any(k in protocol_lower or k in series_desc_lower for k in screen_save_keywords):
        return True

    # 未知协议名（如占位符 "____"）
    unknown_protocols = [str(x) for x in exc_cfg.get('unknown_protocol_names', ['____'])]
    if any(k in str(row.get('ProtocolName', '')) for k in unknown_protocols):
        return True

    # 定位像（localizer/scout/survey）：扫床前低分辨率定位扫描，无诊断价值。
    localizer_keywords = [str(x).lower() for x in exc_cfg.get('localizer_keywords', [])]
    if localizer_keywords and any(k in series_desc_lower or k in protocol_lower for k in localizer_keywords):
        return True

    # 隐藏定位像数值规则（如 haste_pelvis_F_200）：三方位定位扫描堆叠，命名与
    # ImageType 均无标记；特征为片数极少且层间距远大于层厚。白名单保护定量图。
    hidden = exc_cfg.get('hidden_localizer_rules') or {}
    if hidden:
        def _num(value):
            try:
                return float(value)
            except (TypeError, ValueError):
                return None
        total = _num(row.get('TotalFilesInSeries'))
        thickness = _num(row.get('SliceThickness'))
        spacing = _num(row.get('SpacingBetweenSlices'))
        whitelist = [str(x).lower() for x in hidden.get('name_whitelist', [])]
        name_hit = any(k in series_desc_lower or k in protocol_lower for k in whitelist)
        if (total is not None and thickness and spacing and not name_hit
                and total <= hidden.get('total_files_max', 15)
                and spacing / thickness >= hidden.get('spacing_ratio_min', 2.0)):
            return True

    return False


def _get_sequence_family(sequence_class: str, cfg: dict) -> str:
    """
    根据 sequenceClass 和配置中的映射表返回 sequenceFamily。

    未直接命中时，按 sequence_family_suffix_fallback 配置剥离后缀
    （如 '_FAT'、'_WATER'）后重试，兼容带亚型后缀的分类名。

    Args:
        sequence_class: 序列分类名称（如 'T2_TSE', 'DWI' 等）
        cfg: 完整配置字典

    Returns:
        str: sequenceFamily 名称，未映射则返回 'UNKNOWN'
    """
    family_map = cfg.get('sequence_family_map', {})
    if sequence_class in family_map:
        return family_map[sequence_class]
    candidate = str(sequence_class)
    for suffix in cfg.get('sequence_family_suffix_fallback', []):
        suffix = str(suffix)
        if candidate.endswith(suffix):
            candidate = candidate[:-len(suffix)]
            if candidate in family_map:
                return family_map[candidate]
    return 'UNKNOWN'


# ==============================================================================
# Part 2: 阶段一 - 提取原子特征 (Extract Atomic Features)
# ==============================================================================


def extract_atomic_features(df, cfg: dict, progress_callback=None):
    """
    从原始DataFrame中派生出一系列标准化的“原子特征”列。
    这些特征是后续进行序列分类的基础。

    Args:
        df (pd.DataFrame): 包含原始DICOM信息的DataFrame。

    Returns:
        pd.DataFrame: 增加了标准化特征列的DataFrame。
    """
    if progress_callback:
        progress_callback("Stage 1: extracting atomic features...", "extract_atomic_features")
    else:
        print("Stage 1: extracting atomic features...")

    # -- 预处理 --
    # 为关键词匹配准备小写、无空值的列（保护缺失列）
    df['protocolName_lower'] = df.get('ProtocolName', pd.Series(
        index=df.index, dtype=str)).astype(str).str.lower().fillna('')
    # ImageType是权威的DICOM标签，应优先使用
    df['imageType_lower'] = df.get('ImageType', pd.Series(
        index=df.index, dtype=str)).astype(str).str.lower().fillna('')
    if 'DiffusionBValue' in df.columns:
        standard_b = pd.to_numeric(df['DiffusionBValue'], errors='coerce')
        legacy_b = pd.to_numeric(df.get('b_value', pd.Series(index=df.index, dtype=float)), errors='coerce')
        df['b_value'] = standard_b.where(standard_b.notna(), legacy_b)
    # NaN-safe: SeriesDescription 可能包含 NaN(float)，统一转为空字符串
    if 'SeriesDescription' in df.columns:
        df['SeriesDescription'] = df['SeriesDescription'].fillna('').astype(str)
    else:
        df['SeriesDescription'] = ''

    # -- 特征提取 --
    atomic_cfg = cfg.get('atomic_features', {})

    # 1. 方位 (Orientation)
    df['standardOrientation'] = df.apply(lambda r: get_orientation(r, cfg), axis=1)

    # 2. 维度 (Dimension)
    df['standardDimension'] = df.get('MRAcquisitionType', pd.Series(
        index=df.index, dtype=str)).astype(str).fillna('UNKNOWN')

    # 3. 附加技术特征 (布尔型)
    df['isFatSuppressed'] = df.apply(lambda r: detect_fat_suppression(r, cfg), axis=1)

    df['isContrastEnhanced'] = df.apply(
        lambda r: contrast_attributes(r)['contrast_administration_state']['value'] == 'POST', axis=1)

    motion_regex = str(atomic_cfg.get('motion_correction_protocol_regex', 'propeller|blade|radial|star'))
    # P0 fix: 同时检查 ProtocolName 和 SeriesDescription，因为 ProtocolName 可能不包含 motion correction 关键词
    df['hasMotionCorrection'] = (
        df['protocolName_lower'].str.contains(motion_regex, na=False, regex=True)
        | df.get('SeriesDescription', pd.Series(index=df.index, dtype=str)).astype(str).str.lower().str.contains(motion_regex, na=False, regex=True)
    )

    # 4. 图像类型 (Refined ImageType)
    # 优先从权威的'ImageType'字段判断，若无则尝试从协议名猜测
    refined_cfg = atomic_cfg.get('refined_image_type', {})
    derived_keywords = [str(x).lower() for x in refined_cfg.get('derived_keywords', ['derived'])]
    localizer_keywords = [str(x).lower() for x in refined_cfg.get('localizer_keywords', ['localizer', 'survey', 'scout'])]
    original_requires = [str(x).lower() for x in refined_cfg.get('original_requires', ['original', 'primary'])]
    refined_default = str(refined_cfg.get('default', 'OTHER'))

    def get_refined_type(row):
        img_type = row['imageType_lower']
        protocol_name = row['protocolName_lower']
        series_desc = str(row.get('SeriesDescription', '')).lower()
        if any(k in img_type for k in derived_keywords):
            return 'DERIVED'
        # P1: 识别二次成像/非诊断序列
        secondary_img_keywords = ['efilm', 'filming', 'screen save', 'motion curve', 'report']
        if any(k in img_type or k in series_desc for k in secondary_img_keywords):
            return 'DERIVED'
        if any(k in img_type or k in protocol_name or k in series_desc for k in localizer_keywords):
            return 'LOCALIZER'
        if all(k in img_type for k in original_requires):
            return 'ORIGINAL'
        return refined_default
    df['refinedImageType'] = df.apply(get_refined_type, axis=1)
    # 派生图/二次成像便捷标记列（与 MR_YOLO 侧输出对齐）
    df['isDerivedImage'] = df['refinedImageType'].eq('DERIVED')
    df['isSecondaryImage'] = df.get('ImageType', pd.Series('', index=df.index)).apply(lambda v: 'SECONDARY' in parse_multivalue(v))

    if progress_callback:
        progress_callback("Done. Added columns: standardOrientation, standardDimension, isFatSuppressed, etc.", "extract_atomic_features_done")
    else:
        print("Done. Added columns: standardOrientation, standardDimension, isFatSuppressed, etc.")
    return df

# ==============================================================================
# Part 3: 阶段二 - 应用规则进行序列分类 (Classify Sequence)
# ==============================================================================


def get_subtype_suffix(row, cfg: dict):
    """
    获取序列的亚型后缀，用于对Dixon等多输出序列进行精细区分。

    该函数检查SeriesDescription和ImageType，寻找特定的关键词，
    并返回一个标准化的后缀字符串。

    Args:
        row (pd.Series): 包含序列信息的DataFrame行。

    Returns:
        str: 标准化的亚型后缀 (如 '_WATER', '_FAT')，如果没有找到则返回空字符串。
    """
    desc = ' '.join(text_value(row.get(k)) for k in ('ProtocolName', 'protocolName_lower', 'SeriesDescription')).lower()
    component = water_fat_component(row, cfg)
    suffix = {'WATER_ONLY': '_WATER', 'FAT_ONLY': '_FAT',
              'IN_PHASE': '_INPHASE', 'OPPOSED_PHASE': '_OUTPHASE'}.get(component['value'])
    if suffix:
        return suffix
    subtype_cfg = cfg.get('subtype_suffix', {})

    # --- 识别其他可能的多回波/多参数输出 ---
    # 示例：识别不同回波时间的T2*序列
    t2_star_marker = str(subtype_cfg.get('t2_star_echo_marker', 't2_star_echo'))
    split_token = str(subtype_cfg.get('t2_star_echo_split_token', 'echo'))
    echo_suffix_template = str(subtype_cfg.get('echo_suffix_template', '_ECHO{echo_num}'))
    if t2_star_marker in desc:
        try:
            echo_num = ''.join(filter(str.isdigit, desc.split(split_token)[-1]))
            if echo_num:
                return echo_suffix_template.format(echo_num=echo_num)
        except:
            pass  # 解析失败则忽略

    # --- 如果未找到任何亚型关键词，返回空字符串 ---
    return ''


def is_multiva_btfe_cor(row, cfg):
    """Recognize the verified balanced coronal Philips protocol from its raw fingerprint."""
    policy = cfg.get('classification', {}).get('philips_multiva_btfe')
    if not policy:
        return False
    protocol = ' '.join(text_value(row.get('ProtocolName')).casefold().split())
    if protocol not in policy['protocols']:
        return False
    steady_state = row.get('SteadyStatePulseSequence')
    if isinstance(steady_state, str) and steady_state.strip().upper() not in {'', 'FREE_PRECESSION'}:
        return False
    if (protocol != ' '.join(text_value(row.get('SeriesDescription')).casefold().split())
            or text_value(row.get('Manufacturer')).casefold() != 'philips'
            or text_value(row.get('ManufacturerModelName')).casefold() != 'multiva'
            or number(row.get('MagneticFieldStrength')) != 1.5
            or text_value(row.get('MRAcquisitionType')).upper() != '2D'
            or parse_multivalue(row.get('ScanningSequence')) != ['GR']
            or parse_multivalue(row.get('SequenceVariant')) != ['SK']
            or parse_multivalue(row.get('ImageType')) != ['ORIGINAL', 'PRIMARY', 'M_FFE', 'M', 'FFE']
            or number(row.get('FlipAngle')) != 90
            or text_value(row.get('mr_heterogeneous')).casefold() == 'true'
            or text_value(row.get('mr_index_status')).casefold() in {'failed', 'incomplete'}):
        return False
    tr, te = number(row.get('RepetitionTime')), number(row.get('EchoTime'))
    low, high = policy['tr_ms']
    return (tr is not None and te is not None and low <= tr <= high
            and abs(tr - 2 * te) <= policy['tr_minus_twice_te_tolerance_ms'])


@lru_cache(maxsize=64)
def _diffusion_words(keywords):
    """Cache only the configured vocabulary. Digits and vendor separators delimit names."""
    terms = '|'.join(re.escape(str(k).upper()) for k in keywords if k)
    return re.compile(r'(?<![A-Z])(?:' + terms + r')(?![A-Z])' if terms else r'(?!)')


def _diffusion_output(row, cfg):
    """Resolve the output of an acquisition, never its frame order or quantitative scale.

    Empty lets the other MR rules run. UNKNOWN is a conflict and must not fall
    through to classification by TR/TE, an inherited protocol or a sampled b.
    """
    rules = cfg.get('classification', {})
    policy = rules.get('diffusion_outputs', {})
    rule_a = rules.get('ruleA', {})
    desc = text_value(row.get('SeriesDescription')).upper()
    protocol = (text_value(row.get('ProtocolName')) or text_value(row.get('protocolName_lower'))).upper()
    fields = parse_multivalue(row.get('ImageType'))
    tokens = set(fields)

    def named_map(value):
        for label in ('EADC', 'ADC'):
            words = rule_a.get(label, {}).get('protocol_keywords', [label])
            if _diffusion_words(tuple(words)).search(value):
                return label
        return ''

    # Exact VM components only. ADC_UNSPECIFIED also occurs on magnitude images.
    def tagged(values):
        return any(str(v).upper() in tokens for v in values)

    types = policy.get('map_image_types', {'ADC': ['ADC'], 'EADC': ['EADC']})
    maps = {label for label, values in types.items() if tagged(values)}
    trace = tagged(policy.get('trace_image_types', ()))
    signal = tagged(policy.get('signal_image_types', ()))
    contrast = text_value(row.get('AcquisitionContrast')).upper()
    diffusion = contrast in {str(v).upper() for v in policy.get('acquisition_contrasts', ())}
    source = 'ORIGINAL' in tokens and 'DERIVED' not in tokens
    dwi = _diffusion_words(tuple(rules.get('dwi_name_keywords', ['dwi', 'diff', 'trace'])))
    by_name = named_map(desc)
    # A shared protocol such as ep2d_diff_trace_ADC names both outputs.
    # TRACEW can also appear *alongside* an explicit ADC component on the map.
    shared = bool(by_name and desc == protocol and dwi.search(desc))
    standard_b = number(row.get('DiffusionBValue'))
    b = standard_b if standard_b is not None else number(row.get('b_value'))
    # A positive standard b on an original acquisition also covers low-b
    # images. Do not lower the threshold for legacy/private values or b=0.
    by_b = (b is not None and b > 0 and 'DERIVED' not in tokens and (not contrast or diffusion)
            and (b > safe_to_numeric(rules.get('dwi_b_value_min', 50))
                 or (source and standard_b is not None)))
    if len(maps) > 1 or (maps and by_name and not shared and by_name not in maps):
        result = 'UNKNOWN'
    elif maps:
        result = next(iter(maps))
    elif shared:
        result = 'DWI' if trace or signal else 'UNKNOWN'
    elif by_name:
        result = 'UNKNOWN' if trace else by_name
    elif trace or signal or dwi.search(desc):
        result = 'DWI'
    elif protocol_map := named_map(protocol):
        result = protocol_map
    elif diffusion or (source and 'DIFFUSION' in tokens) or dwi.search(protocol) or by_b:
        result = 'DWI'
    else:
        return ''

    # Retain auxiliary outputs as metadata without treating them as signal.
    # SECONDARY alone is also used on genuine diagnostic reconstructions.
    auxiliary = _diffusion_words(tuple(policy.get('auxiliary_keywords', ())))
    if any(auxiliary.search(value) for value in (desc, protocol, *fields[2:])):
        return 'DERIVED'
    capture = policy.get('secondary_capture_pattern')
    if (capture and {'DERIVED', 'SECONDARY'} <= tokens and number(row.get('TotalFilesInSeries')) == 1
            and number(row.get('NumberOfFrames')) in (None, 1)
            and not text_value(row.get('ImageOrientationPatient')) and not text_value(row.get('ImagePositionPatient'))
            and re.search(capture, desc)):
        return 'DERIVED'
    if result == 'DWI':
        dti = str(rules.get('dti_name_keyword', 'dti')).upper()
        if dti and _diffusion_words((dti,)).search(desc + ' ' + protocol):
            return str(rules.get('dti_class', 'DTI'))
        return str(rules.get('dwi_class', 'DWI'))
    return result


def classify_sequence(row, cfg: dict):
    """
    应用层级规则，对每个序列进行分类，确定其核心名称。(版本 v3)

    此版本特性：
    - 根据磁场强度动态调整TR/TE/TI阈值。
    - 优先识别T1/T2 Map等特殊序列。
    - 强化了当物理参数无效或超出范围时的备用（兜底）分类逻辑。
    - 将'blade'等运动校正技术作为后缀处理。

    Args:
        row (pd.Series): 包含原子特征的一行数据。

    Returns:
        str: 序列的分类名称。
    """
    # --- 1. 参数提取与准备 ---
    name = row.get('protocolName_lower', '')
    SeriesDescription= str(row.get('SeriesDescription', '')).lower()
    scan_seq = str(row.get('ScanningSequence', '')).lower()
    seq_variant = str(row.get('SequenceVariant', '')).lower()
    img_type = row.get('refinedImageType', '')
    raw_image_type = str(row.get('ImageType', '')).lower()
    standardDimension= row.get('standardDimension', '')
    # NaN-safe: 确保拼接时不因 NaN(float) 导致 TypeError
    if name != name:  # NaN check
        name = ''
    combined_name = str(name) + ' ' + SeriesDescription  # 提前定义，供 RuleB/C 共用

    tr = safe_to_numeric(row.get('RepetitionTime'))
    te = safe_to_numeric(row.get('EchoTime'))
    ti = safe_to_numeric(row.get('InversionTime'))
    fa = safe_to_numeric(row.get('FlipAngle'))
    etl = safe_to_numeric(row.get('EchoTrainLength'))
    
    base_class = 'UNKNOWN'
    seq_family = 'UNKNOWN'

    classification_cfg = cfg.get('classification', {})
    P = field_thresholds(row, cfg)


    # --- 3. 分类规则引擎 (按优先级) ---

    # --- 规则A: 优先处理基于名称的、明确的特殊序列 ---
    ruleA = classification_cfg.get('ruleA', {})

    # Helper: check keywords against both ProtocolName and SeriesDescription
    def _check_keywords(rule_name, default_keywords, check_name=True, check_desc=True):
        keywords = [str(x).lower() for x in ruleA.get(rule_name, {}).get('protocol_keywords', default_keywords)]
        if check_name and any(k in name for k in keywords):
            return True
        if check_desc and any(k in SeriesDescription for k in keywords):
            return True
        return False

    localizer_rule = ruleA.get('LOCALIZER', {})
    localizer_keywords = [str(x).lower() for x in localizer_rule.get('protocol_keywords', ['localizer', 'survey', 'scout', 'loc'])]
    localizer_img_type = str(localizer_rule.get('refinedImageType', 'LOCALIZER'))
    diffusion_output = _diffusion_output(row, cfg)
    mip_rule = ruleA.get('MIP', {})
    mip_keywords = mip_rule.get('keywords', mip_rule.get('series_description_keywords', ['mip']))
    is_mip = any(str(k).lower() in combined_name or str(k).lower() in raw_image_type for k in mip_keywords)
    if any(k in name for k in localizer_keywords) or any(k in SeriesDescription for k in localizer_keywords) or img_type == localizer_img_type:
        base_class = 'LOCALIZER'
    elif _check_keywords('T1_MAP', ['t1_map', 't1map']):
        base_class = 'T1_MAP'
    elif _check_keywords('T2_MAP', ['t2_map', 't2map']):
        base_class = 'T2_MAP'
    elif diffusion_output in ('UNKNOWN', 'DERIVED'):
        return diffusion_output
    elif diffusion_output in ('ADC', 'EADC', 'FA_MAP') and not is_mip:
        base_class = diffusion_output
    elif _check_keywords('FA_MAP', ['fa_map']):
        base_class = 'FA_MAP'
    elif (_check_keywords('SUBTRACTION', ['sub', 'subtract'])
          or (dce_series_role(row) or {}).get('role') == 'subtraction'):
        base_class = 'SUBTRACTION'
    elif _check_keywords('MRA', ['mra', 'mrv', 'tof']):
        base_class = 'MRA'
    elif _check_keywords('SWI', ['swi', 'swan']):
        base_class = 'SWI'
    elif _check_keywords('PWI', ['pwi', 'perf', 'dsc']):
        base_class = 'PWI'
    elif _check_keywords('MRS', ['mrs', 'svs', 'csi', 'spectro']):
        base_class = 'MRS'
    elif any(k in SeriesDescription for k in [str(x).lower() for x in ruleA.get('BREATH MOVEMENT', {}).get('series_description_keywords', ['resp'])]):
        base_class = 'BREATH MOVEMENT'
    elif is_mip:
        base_class = 'MIP'
    elif _check_keywords('MRCP', ['mrcp', 'cholangio', 'biliary']):
        base_class = 'MRCP'
    elif diffusion_output:
        base_class = diffusion_output
    elif is_multiva_btfe_cor(row, cfg):
        base_class = 'GRE_STEADY_STATE'

    # Vendor MRCP source volumes are often named only as heavy-T2 SPACE/SPC
    # (e.g. t2_spc_rst_cor_p4_320_iso) without MRCP keywords in the name.
    # Detect by physics: 3D SE with very high TE/ETL and thin slices.
    if base_class == 'UNKNOWN':
        mrcp_cfg = classification_cfg.get('physical_mrcp', {})
        body_part = str(row.get('BodyPartExamined', '')).strip().upper()
        allowed_body_parts = {str(x).upper() for x in mrcp_cfg.get('body_parts', [])}
        source_only = bool(mrcp_cfg.get('source_only', True))
        is_source = img_type != 'DERIVED' if source_only else True
        is_spin_echo = any(
            str(token).lower() in scan_seq
            for token in mrcp_cfg.get('scanning_sequence_tokens', ['se'])
        )
        dimension_cfg = mrcp_cfg.get('dimensions', {}).get(
            str(standardDimension).upper(), {}
        )
        slice_thickness = safe_to_numeric(row.get('SliceThickness'))
        min_te = safe_to_numeric(dimension_cfg.get('min_echo_time_ms'))
        min_etl = safe_to_numeric(dimension_cfg.get('min_echo_train_length'))
        max_slice = safe_to_numeric(dimension_cfg.get('max_slice_thickness_mm'))
        matches = (
            bool(dimension_cfg)
            and (not allowed_body_parts or body_part in allowed_body_parts)
            and is_source
            and is_spin_echo
            and pd.notnull(te) and (pd.isnull(min_te) or te >= min_te)
            and (pd.isnull(min_etl) or (pd.notnull(etl) and etl >= min_etl))
            and (pd.isnull(max_slice) or (
                pd.notnull(slice_thickness) and slice_thickness <= max_slice
            ))
        )
        if matches:
            base_class = str(mrcp_cfg.get('class', 'MRCP'))

    # Long-TI T2 dark-fluid protocols can omit IR from ScanningSequence.
    if base_class == 'UNKNOWN':
        dark_fluid_token = classification_cfg.get('fallback', {}).get(
            'tse_dark_fluid_to_flair', 'tse_dark_fluid'
        )
        normalized_name = re.sub(r'[\s_-]+', '_', combined_name)
        dark_fluid_token = re.sub(r'[\s_-]+', '_', str(dark_fluid_token).lower())
        if (dark_fluid_token and dark_fluid_token in normalized_name
                and pd.notnull(ti) and ti >= safe_to_numeric(P.get('flair_ti_min'))
                and pd.notnull(te) and te > safe_to_numeric(P.get('t2_te_min'))):
            base_class = 'T2_FLAIR'

    # Structured acquisition attributes precede general parameter/name inference.
    if base_class == 'UNKNOWN':
        attrs = build_semantics(row, cfg)
        weight, family = attrs['contrast_weighting'], attrs['pulse_family']
        if weight['status'] == 'known' and family['status'] in ('known', 'inferred'):
            if weight['value'] in ('T1', 'T2', 'PD') and family['value'] in ('SE', 'TSE', 'GRE'):
                base_class = weight['value'] + '_' + family['value']

    # --- 规则B: 基于物理参数的核心分类 (仅当规则A未命中时执行) ---
    if base_class == 'UNKNOWN':
        # 物理规则1: fMRI，扩散输出已在规则 A 统一判定
        fmri_cfg = classification_cfg.get('fmri', {})
        fmri_seq_token = str(fmri_cfg.get('scan_seq_token', 'ep')).lower()
        fmri_name_keywords = [str(x).lower() for x in fmri_cfg.get('protocol_keywords', ['fmri', 'bold'])]
        fmri_class = str(fmri_cfg.get('class', 'fMRI_BOLD'))
        if fmri_seq_token in scan_seq and any(k in combined_name for k in fmri_name_keywords):
            base_class = fmri_class

        # 物理规则2/3: 仅当仍未知时，继续形态学判断
        if base_class == 'UNKNOWN':
            # 物理规则2: 反转恢复 (FLAIR, STIR)
            flair_ti_min = safe_to_numeric(P.get('flair_ti_min'))
            if ('IR' in parse_multivalue(row.get('ScanningSequence')) or str(row.get('InversionRecovery', '')).upper() == 'YES') and pd.notnull(ti) and ti >= flair_ti_min:
                base_class = 'T2_FLAIR'
            elif is_stir_candidate(row, cfg):
                base_class = 'T2_STIR'
            else:
                # 物理规则3: 形态学成像 (T1, T2, PD)
                # 3a. 判断序列家族
                fam_cfg = classification_cfg.get('sequence_family', {})
                gre_token = str(fam_cfg.get('gre_token', 'gr')).lower()
                se_token = str(fam_cfg.get('se_token', 'se')).lower()
                ss_token = str(fam_cfg.get('steady_state_seq_variant_token', 'ss')).lower()
                sp_token = str(fam_cfg.get('spoiled_seq_variant_token', 'sp')).lower()

                if gre_token in scan_seq:
                    if ss_token in seq_variant:
                        seq_family = 'GRE_STEADY_STATE'
                    elif sp_token in seq_variant:
                        seq_family = 'GRE_SPOILED'
                    else:
                        seq_family = 'GRE'
                elif se_token in scan_seq:
                    single_shot_keywords = [str(x).lower() for x in fam_cfg.get('single_shot_protocol_keywords', ['haste', 'ssfse'])]
                    single_shot_etl_min = safe_to_numeric(fam_cfg.get('single_shot_etl_min', 128))
                    # P1 fix: 3D TSE (SPACE/CUBE) 的ETL也可能很大，不应误判为单发
                    is_3d = str(standardDimension).upper() == '3D'
                    has_single_shot_name = any(k in name for k in single_shot_keywords) or any(k in SeriesDescription for k in single_shot_keywords)
                    has_single_shot_etl = pd.notnull(etl) and etl > single_shot_etl_min and not is_3d
                    if has_single_shot_name or has_single_shot_etl:
                        seq_family = 'SE_SingleShot'
                    elif pd.notnull(etl) and etl > 1:
                        seq_family = 'TSE'
                    else:
                        seq_family = 'SE'
                ge_prop_cfg = classification_cfg.get('ge_propeller', {})
                ge_prop_token = str(ge_prop_cfg.get('scanning_sequence_token', 'rm')).lower()
                if ge_prop_token in scan_seq:
                    if pd.notnull(etl) and etl > 1:
                        seq_family = str(ge_prop_cfg.get('etl_gt_1_family', 'TSE'))
                    elif pd.isnull(etl):
                        # ETL缺失时，Propeller默认归为TSE（临床常规）
                        seq_family = str(ge_prop_cfg.get('etl_gt_1_family', 'TSE'))
                    else:
                        seq_family = str(ge_prop_cfg.get('etl_lte_1_family', 'SE'))

                # 3b. 根据家族和TR/TE判断对比度
                if seq_family == 'SE_SingleShot':
                    base_class = 'T2_SE_SingleShot'  # HASTE/SSFSE本质是T2加权
                elif seq_family != 'UNKNOWN':
                    if te > safe_to_numeric(P.get('t2_te_min')):
                        base_class = 'T2_' + seq_family
                    elif tr < safe_to_numeric(P.get('t1_tr_max')) and te < safe_to_numeric(P.get('t1_te_max')):
                        # P1 fix: TrueFISP/bFFE/FIESTA 等 steady state 序列若名称含 t2，归为 T2
                        if 't2' in combined_name and seq_family in ('GRE_STEADY_STATE', 'GRE'):
                            base_class = 'T2_' + seq_family
                        else:
                            base_class = 'T1_' + seq_family
                    elif tr > safe_to_numeric(P.get('t2_tr_min')) and te < safe_to_numeric(P.get('pd_te_max')) and ('pd' in name or 'pd' in SeriesDescription or 'proton' in name or 'proton' in SeriesDescription):
                        base_class = 'PD_' + seq_family

    # --- 规则C: 兜底方案 - 基于名称的最终猜测 (仅当以上规则全部失败) ---
    if base_class == 'UNKNOWN':
        fallback_cfg = classification_cfg.get('fallback', {})
        class_names = fallback_cfg.get('class_names', {})
        t2_name_based = str(class_names.get('t2_name_based', 'T2_NAME_BASED'))
        t1_name_based = str(class_names.get('t1_name_based', 'T1_NAME_BASED'))
        t2_tse = str(class_names.get('t2_tse', 'T2_TSE'))
        t2_se = str(class_names.get('t2_se', 'T2_SE'))
        t1_tse = str(class_names.get('t1_tse', 'T1_TSE'))
        t1_se = str(class_names.get('t1_se', 'T1_SE'))
        t1_gre_flash3d = str(class_names.get('t1_gre_flash3d', 'T1_GRE_FLASH3D'))

        # P0 fix: 当 ProtocolName 不包含关键词时，回退检查 SeriesDescription
        if 't2' in combined_name:
            if seq_family == 'UNKNOWN':
                tse_tokens = [str(x).lower() for x in fallback_cfg.get('tse_tokens', ['tse', 'fse', 'space', 'cube', 'haste', 'ssfse'])]
                if any(t in combined_name for t in tse_tokens):
                    base_class = t2_tse
                elif str(fallback_cfg.get('se_token', 'se')).lower() in combined_name:
                    base_class = t2_se
                else:
                    base_class = t2_name_based
            else:
                base_class = 'T2_' + seq_family

        if str(fallback_cfg.get('tse_dark_fluid_to_flair', 'tse_dark_fluid')).lower() in combined_name:
            base_class = 'T2_FLAIR'
        elif 't1' in combined_name:
            if seq_family == 'UNKNOWN':
                tse_tokens = [str(x).lower() for x in fallback_cfg.get('tse_tokens', ['tse', 'fse', 'space', 'cube', 'haste', 'ssfse'])]
                if any(t in combined_name for t in tse_tokens):
                    base_class = t1_tse
                elif str(fallback_cfg.get('se_token', 'se')).lower() in combined_name:
                    base_class = t1_se
                elif (
                    all(t in name for t in [str(x).lower() for x in fallback_cfg.get('mpr_iso_tokens', ['mpr', 'iso'])])
                    and standardDimension == str(fallback_cfg.get('requires_dimension_for_flash3d', '3D'))
                ):
                    base_class = t1_gre_flash3d
                else:
                    base_class = t1_name_based
            else:
                base_class = 'T1_' + seq_family
        elif 'pd' in combined_name or 'proton' in combined_name:
            base_class = 'PD_' + seq_family
        elif 'flair' in combined_name or 'tirm' in combined_name:
            base_class = 'T2_FLAIR'
        elif 'stir' in combined_name:
            base_class = 'T2_STIR'
        elif 'magic' in combined_name:
            base_class = 'T2_TSE'  # GE MAGiC: multi-contrast, closest to T2

    # --- 4. 后处理：附加属性后缀 ---
    if base_class != 'UNKNOWN':
        if base_class == 'T1_GRE_STEADY_STATE' and philips_dual_ffe_phase(row, cfg):
            base_class = 'T1_GRE'
        # 附加Dixon等多输出序列的亚型后缀
        final_class = base_class + get_subtype_suffix(row, cfg)

        # 附加运动校正技术后缀
        mc_cfg = classification_cfg.get('motion_correction', {})
        mc_keywords = [str(x).lower() for x in mc_cfg.get('protocol_keywords', ['blade', 'propeller'])]
        mc_suffix = str(mc_cfg.get('suffix', '_MC'))
        if any(k in name for k in mc_keywords) or row.get('hasMotionCorrection'):
            final_class += mc_suffix

        return final_class
    return 'UNKNOWN'


def philips_multiva_diffusion_outputs(df, cfg):
    """Identify the verified s0/s50/s800 protocol from complete, matched studies."""
    policy = cfg.get('classification', {}).get('philips_multiva_diffusion_triplet')
    if not policy or 'ManufacturerModelName' not in df:
        return []
    b_values = policy['protocol_b_values']
    candidates = df[df['protocolName_lower'].isin(b_values)
                    & df['ManufacturerModelName'].str.strip().str.casefold().eq('multiva')]
    if candidates.empty:
        return []
    fingerprint_numbers = ('RepetitionTime', 'EchoTime', 'EchoTrainLength', 'FlipAngle',
                           'SliceThickness', 'SpacingBetweenSlices', 'TotalFilesInSeries')
    fingerprint_vectors = ('PixelSpacing', 'ImageOrientationPatient', 'ImagePositionPatient')
    groups = {}
    for index, row in candidates.iterrows():
        name = row['protocolName_lower']
        study = text_value(row.get('StudyInstanceUID'))
        series = text_value(row.get('SeriesInstanceUID'))
        explicit_b = number(row.get('b_value'))
        if (row.get('sequenceClass') not in {'UNKNOWN', 'DWI'} or not study or not series
                or text_value(row.get('Manufacturer')).casefold() != 'philips'
                or name != text_value(row.get('SeriesDescription')).casefold()
                or text_value(row.get('MRAcquisitionType')).upper() != '2D'
                or number(row.get('MagneticFieldStrength')) != policy['field_strength_t']
                or number(row.get('EchoTime')) != policy['echo_time_ms']
                or number(row.get('EchoTrainLength')) not in policy['echo_train_lengths']
                or parse_multivalue(row.get('ScanningSequence')) != ['SE']
                or parse_multivalue(row.get('SequenceVariant')) != ['SK']
                or parse_multivalue(row.get('ScanOptions')) != ['FS']
                or parse_multivalue(row.get('ImageType')) != ['ORIGINAL', 'PRIMARY', 'M_SE', 'M', 'SE']
                or number(row.get('InversionTime')) not in {None, 0}
                or text_value(row.get('InversionRecovery')).upper() == 'YES'
                or text_value(row.get('mr_heterogeneous')).lower() == 'true'
                or text_value(row.get('mr_index_status')).lower() in {'incomplete', 'failed'}
                or (explicit_b is not None and explicit_b != b_values[name])):
            continue
        scalars = tuple(number(row.get(field)) for field in fingerprint_numbers)
        vectors = tuple(tuple(number(value) for value in parse_multivalue(row.get(field)))
                        for field in fingerprint_vectors)
        if (None in scalars or tuple(map(len, vectors)) != (2, 6, 3)
                or any(None in vector for vector in vectors)):
            continue
        groups.setdefault((study, scalars, vectors), []).append((index, name, series))
    return [index for group in groups.values()
            if {name for _, name, _ in group} == set(b_values)
            and len(group) == len({series for _, _, series in group}) == len(b_values)
            for index, _, _ in group]


def extract_hardware_features(df, cfg: dict, progress_callback=None):
    """
    阶段三：提取硬件环境与高级参数特征。

    此函数对硬件相关字段进行标准化处理，为最精细粒度的图像质量比较提供依据。
    它处理磁场强度、设备制造商和设备型号，将多样化的原始输入统一为标准格式。

    Args:
        df (pd.DataFrame): 已完成原子特征提取的DataFrame。

    Returns:
        pd.DataFrame: 增加了标准化硬件特征列的DataFrame。
    """
    if progress_callback:
        progress_callback("Stage 2: extracting hardware features and advanced parameters...", "extract_hardware_features")
    else:
        print("Stage 2: extracting hardware features and advanced parameters...")

    # --- 1. 标准化磁场强度 (MagneticFieldStrength) ---
    # 原始数据可能是1.5, 3.0, 或接近的浮点数如1.4999。
    # 我们将其归类到标准的分类中，以增强鲁棒性。

    # 首先确保字段为数值类型，无效值转为NaN
    field_strength_num = df.get('MagneticFieldStrength', pd.Series(
        index=df.index)).apply(safe_to_numeric)

    # 定义分类边界和标签
    hw_cfg = cfg.get('hardware', {})
    fs_bins_cfg = hw_cfg.get('field_strength_bins', {})
    bins = fs_bins_cfg.get('bins', [-999999, 1.0, 2.0, 4.0, 999999])
    labels = fs_bins_cfg.get('labels', ['Low-Field', '1.5T', '3.0T', 'High-Field'])
    right = fs_bins_cfg.get('right', False)

    df['standardFieldStrength'] = pd.cut(
        field_strength_num, bins=bins, labels=labels, right=right)
    # 将结果转为字符串，并填充未知值
    df['standardFieldStrength'] = df['standardFieldStrength'].astype(
        str).fillna('UNKNOWN')

    # --- 2. 标准化设备制造商 (Manufacturer) ---
    # 原始数据可能包含'SIEMENS', 'Philips Medical Systems', 'GE MEDICAL SYSTEMS'等不同写法。

    # 使用一个条件列表进行映射，np.select比多层if/else更清晰高效
    m_lower = df.get('Manufacturer', pd.Series(index=df.index)
                     ).astype(str).str.lower().fillna('')

    manufacturer_map = hw_cfg.get('manufacturer_map', [
        {"pattern": "siemens", "name": "Siemens"},
        {"pattern": "philips", "name": "Philips"},
        {"pattern": "ge medical|ge healthcare", "name": "GE"},
        {"pattern": "uih|united imaging", "name": "UIH"},
        {"pattern": "anke", "name": "Anke"},
        {"pattern": "canon", "name": "Canon"},
        {"pattern": "fujifilm", "name": "Fujifilm"},
        {"pattern": "hitachi", "name": "Hitachi"},
        {"pattern": "mindray", "name": "Mindray"},
        {"pattern": "shimadzu", "name": "Shimadzu"}
    ])
    manufacturer_default = hw_cfg.get('manufacturer_default', 'Other')

    conditions = [m_lower.str.contains(entry['pattern'], na=False, regex=True) for entry in manufacturer_map]
    choices = [entry['name'] for entry in manufacturer_map]

    df['standardManufacturer'] = np.select(
        conditions, choices, default=manufacturer_default)

    # --- 3. 清理设备型号 (ManufacturerModelName) ---
    # 型号通常比较具体，我们主要做一些基础的清理，如转小写、去首尾空格。
    df['cleanedModelName'] = df.get('ManufacturerModelName', pd.Series(index=df.index))\
        .astype(str).str.lower().str.strip().fillna('unknown')

    if progress_callback:
        progress_callback("Done. Added columns: standardFieldStrength, standardManufacturer, cleanedModelName.", "extract_hardware_features_done")
    else:
        print("Done. Added columns: standardFieldStrength, standardManufacturer, cleanedModelName.")
    return df


def _update_contrast_columns(df):
    states = df.apply(lambda r: contrast_attributes(r)['contrast_administration_state']['value'], axis=1)
    df['contrast_administration_state'] = states
    df['dynamicPhase'] = states
    df['isContrastEnhanced'] = states.eq('POST')
    return df


def analyze_dce_protocols(df):
    """Preserve explicit DCE phase order separately from the generic repeat heuristic."""
    df['dce_role'] = ''
    df['dce_phase_index'] = pd.Series(index=df.index, dtype='Int64')
    df['dce_order_status'] = 'unknown'
    df['dce_order_evidence'] = ''
    groups = {}
    for idx, row in df.iterrows():
        role = dce_series_role(row)
        study = text_value(row.get('StudyInstanceUID'))
        uid = text_value(row.get('SeriesInstanceUID'))
        if not role or not study or not uid:
            continue
        df.loc[idx, 'dce_role'] = role['role']
        try:
            evidence = json.loads(text_value(row.get('dce_source_evidence')) or '{}')
        except (TypeError, ValueError):
            evidence = {}
        phases = evidence.get('phases', [])
        if role['role'] == 'packed_raw':
            # Source temporal IDs are not an output NIfTI frame permutation.
            df.loc[idx, 'dce_order_evidence'] = json.dumps(dict(protocol=role, source_phases=phases,
                                                              output_mapping='UNVERIFIED', cross_phase_intensity='UNVERIFIED'))
            continue
        phase = phases[0] if len(phases) == 1 else {}
        key = (study, text_value(row.get('FrameOfReferenceUID')), role['protocol'], role['role'])
        groups.setdefault(key, []).append((idx, uid, role, phase, row))
    for key, members in groups.items():
        if len({m[1] for m in members}) != len(members):
            continue
        expected = members[0][2]['expected_post']
        role_name = key[-1]
        numbers = [number(m[4].get('SeriesNumber')) for m in members]
        labels = [m[2]['phase'] for m in members]
        if expected is not None:
            # Siemens AcquisitionNumber is shared by raw and matching SUB;
            # the scanner uses 1 for baseline and 2..N+1 for enhancements.
            ids = [m[3].get('acquisition_numbers', []) for m in members]
            if all(len(x) == 1 and x[0].isdigit() for x in ids):
                labels = [int(x[0])-1 for x in ids]
                basis = 'source_acquisition_number'
            elif (len(members) == expected + (role_name == 'raw')
                  and all(n is not None and float(n).is_integer() for n in numbers) and len(set(numbers)) == len(numbers)):
                rank = {n: j + (role_name == 'subtraction') for j,n in enumerate(sorted(numbers))}
                labels = [rank[n] for n in numbers]
                basis = 'protocol_series_number'
            else:
                continue
        else:
            basis = 'vendor_phase_label'
        if (any(n is None or n < (role_name == 'subtraction') for n in labels)
                or len(set(labels)) != len(labels) or (expected is not None and max(labels) > expected)):
            continue
        ordered = sorted(zip(labels, members), key=lambda x: x[0])
        clocks = [m[3].get('clock') for _, m in ordered]
        if (all(clocks) and len({c[0] for c in clocks}) == 1
                and any(a[1] >= b[1] for a,b in zip(clocks, clocks[1:]))):
            # A conflicting physical acquisition clock must remain visible.
            for _, m in ordered:
                df.loc[m[0], 'dce_order_status'] = 'conflict'
            continue
        complete = (expected is not None and labels and set(labels)==set(range(int(role_name=='subtraction'),expected+1)))
        spatial = all(m[3].get('grid_sha256') for _,m in ordered)
        shared_grid = spatial and len({m[3]['grid_sha256'] for _,m in ordered})==1
        for n,m in ordered:
            idx,_,role,phase,_ = m
            df.loc[idx, 'dce_phase_index'] = n
            df.loc[idx, 'dce_order_status'] = 'source_ordered' if phase and basis != 'protocol_series_number' else 'protocol_ordered'
            df.loc[idx, 'dce_order_evidence'] = json.dumps(dict(basis=basis, protocol=role,
                observed_phase_indices=sorted(labels), declared_phase_set_complete=complete,
                source_phase=phase, shared_source_grid=shared_grid, output_mapping='UNVERIFIED', cross_phase_intensity='UNVERIFIED'))
    return df


def analyze_dynamic_series(df, cfg: dict, progress_callback=None):
    """Find candidate repeated acquisitions; repetition alone says nothing about contrast.

    Missing geometry or acquisition parameters never match each other. Candidate
    correspondence is not a registration claim. Time ties are left unindexed.
    """
    df['dynamicGroup'] = pd.Series(index=df.index, dtype='Int64')
    df['temporal_group'] = pd.Series(index=df.index, dtype='Int64')
    df['temporal_index'] = pd.Series(index=df.index, dtype='Int64')
    df['temporal_relation_status'] = 'unknown'
    df['temporal_evidence'] = ''
    df = analyze_dce_protocols(_update_contrast_columns(df))
    if 'StudyInstanceUID' not in df.columns:
        return df
    excluded = set(cfg.get('dynamic', {}).get('exclude_sequence_classes', [])) | {'EXCLUDED', 'UNKNOWN'}
    fingerprints = {}
    for idx, row in df.iterrows():
        study = text_value(row.get('StudyInstanceUID'))
        uid = text_value(row.get('SeriesInstanceUID'))
        if (not study or not uid or row.get('sequenceClass') in excluded
                or row.get('sequenceFamily') in excluded):
            continue
        # No NA sentinel may make missing values into positive matching evidence.
        fp = [study, text_value(row.get('FrameOfReferenceUID')), row.get('sequenceClass')]
        for key, length in [('ImageOrientationPatient', 6), ('ImagePositionPatient', 3)]:
            vals = [number(v) for v in parse_multivalue(row.get(key))]
            if len(vals) != length or any(v is None for v in vals):
                break
            if key == 'ImageOrientationPatient':
                a, b = np.array(vals[:3]), np.array(vals[3:])
                if abs(np.linalg.norm(a) - 1) > .01 or abs(np.linalg.norm(b) - 1) > .01 or abs(a @ b) > .01:
                    break
            fp.append(tuple(round(v, 2) for v in vals))
        else:
            params = [number(row.get(k)) for k in ('SliceThickness', 'RepetitionTime', 'EchoTime', 'FlipAngle')]
            if any(v is None for v in params):
                continue
            fp.extend(round(v, 1) for v in params)
            fp.extend((text_value(row.get('MRAcquisitionType')), water_fat_component(row, cfg)['value']))
            fingerprints.setdefault(tuple(fp), []).append((idx, uid))
    group_id = 1
    for fp, members in fingerprints.items():
        if len({uid for _, uid in members}) < 2 or len({uid for _, uid in members}) != len(members):
            continue
        indices = [idx for idx, _ in members]
        df.loc[indices, 'dynamicGroup'] = group_id
        df.loc[indices, 'temporal_group'] = group_id
        # Frame UID and coverage are desirable evidence, never assumed from missing values.
        df.loc[indices, 'temporal_relation_status'] = 'candidate'
        relation = dict(rule_id='repeated-acquisition-candidate', rule_version=RULE_VERSION,
                        geometry='representative_position_and_orientation',
                        frame_of_reference_present=bool(fp[1]), coverage='unverified', registration='unverified')
        df.loc[indices, 'temporal_evidence'] = json.dumps(relation)
        timed = [(idx, *acquisition_time(df.loc[idx])) for idx in indices]
        valid = all(t[1] is not None for t in timed)
        if valid and len({t[1][0] for t in timed}) == 1 and len({t[1] for t in timed}) == len(timed):
            for order, (idx, _, source) in enumerate(sorted(timed, key=lambda t: t[1])):
                df.loc[idx, 'temporal_index'] = order
                df.loc[idx, 'temporal_evidence'] = json.dumps(dict(relation, time_source=source))
        group_id += 1
    return df


def propagate_enhancement_status(df, cfg: dict, progress_callback=None):
    """Optional conservative propagation using complete comparable acquisition dates.

    Explicit PRE/CONFLICT and negative agent records are protected. Time-only values
    cannot resolve midnight. Custom phases stay in dynamicPhase; the canonical state
    and V2 evidence always use POST for an inferred post-contrast acquisition.
    """
    if not cfg.get('propagate', {}).get('enabled', False) or 'StudyInstanceUID' not in df:
        return df
    if 'contrast_propagation_evidence' not in df.columns:
        df['contrast_propagation_evidence'] = ''
    for _, group in df.groupby('StudyInstanceUID'):
        posts = [(idx, acquisition_time(r)[0]) for idx, r in group.iterrows()
                 if contrast_attributes(r)['contrast_administration_state']['value'] == 'POST']
        for idx, row in group.iterrows():
            contrast = contrast_attributes(row)
            if contrast['contrast_administration_state']['value'] != 'UNKNOWN':
                continue
            if contrast['contrast_agent_recorded']['value'] is False:
                continue
            if not str(row.get('sequenceClass', '')).startswith('T1_'):
                continue
            key, target_time_source = acquisition_time(row)
            prior = [(source_idx, t) for source_idx, t in posts
                     if t and key and t[0] == key[0] and key[1] > t[1]] if key and key[0] != 'TM' else []
            if prior:
                source_idx, source_time = max(prior, key=lambda item: item[1][1])
                source = df.loc[source_idx]
                propagated = str(cfg.get('propagate', {}).get('propagated_phase', 'POST_PROPAGATED'))
                evidence = {
                    'source_series_instance_uid': text_value(source.get('SeriesInstanceUID')),
                    'source_time_seconds': source_time[1], 'target_time_seconds': key[1],
                    'time_basis': key[0], 'source_time_field': acquisition_time(source)[1],
                    'target_time_field': target_time_source,
                    'rule_id': 'post-acquisition-propagation', 'rule_version': RULE_VERSION,
                }
                df.loc[idx, 'dynamicPhase'] = propagated
                df.loc[idx, 'contrast_administration_state'] = 'POST'
                df.loc[idx, 'isContrastEnhanced'] = True
                df.loc[idx, 'contrast_propagation_evidence'] = json.dumps(evidence, ensure_ascii=False)
    return df


# ==============================================================================
# 主流程封装 (Main Workflow)
# ==============================================================================


def process_mri_dataframe(df, cfg: Optional[Dict] = None, config_path: Optional[str] = None, progress_callback=None):
    """
    对包含MRI序列信息的DataFrame执行完整的分类流程。
    """
    cfg = _get_cfg(cfg, config_path)
    df_copy = df.copy()
    if df_copy.empty:
        df_copy['mr_semantics_v2'] = pd.Series(index=df_copy.index, dtype=str)
        df_copy['protocolReviewReason'] = pd.Series(index=df_copy.index, dtype=str)
        return df_copy

    # Stage 0: 排除空元数据、ExamCard 等非诊断行
    if progress_callback:
        progress_callback("Stage 0: filtering excluded rows (empty metadata, ExamCard, etc.)...", "filter_excluded_rows")
    else:
        print("Stage 0: filtering excluded rows (empty metadata, ExamCard, etc.)...")
    # 先生成 protocolName_lower 供 _is_excluded_row 使用
    df_copy['protocolName_lower'] = df_copy.get('ProtocolName', pd.Series(
        index=df_copy.index, dtype=str)).astype(str).str.lower().fillna('')
    if 'SeriesDescription' in df_copy.columns:
        df_copy['SeriesDescription'] = df_copy['SeriesDescription'].fillna('').astype(str)
    else:
        df_copy['SeriesDescription'] = ''
    excluded_mask = df_copy.apply(lambda r: _is_excluded_row(r, cfg), axis=1)
    df_copy.loc[excluded_mask, 'sequenceClass'] = 'EXCLUDED'

    # Stage 1: atomic features（仅处理未被排除的行）
    df_featured = extract_atomic_features(df_copy, cfg, progress_callback=progress_callback)

    # Stage 2: hardware features
    df_hardware_featured = extract_hardware_features(df_featured, cfg, progress_callback=progress_callback)

    # Stage 3: classification（跳过已标记为 EXCLUDED 的行）
    if progress_callback:
        progress_callback("Stage 3: classifying sequences...", "classify_sequence")
    else:
        print("Stage 3: classifying sequences...")
    not_excluded = df_hardware_featured['sequenceClass'] != 'EXCLUDED'
    df_classified = df_hardware_featured[not_excluded].apply(lambda r: classify_sequence(r, cfg), axis=1)
    df_hardware_featured.loc[not_excluded, 'sequenceClass'] = df_classified
    diffusion_outputs = philips_multiva_diffusion_outputs(df_hardware_featured, cfg)
    df_hardware_featured.loc[diffusion_outputs, 'sequenceClass'] = 'DWI'

    # Stage 3c: 计算 sequenceFamily
    if progress_callback:
        progress_callback("Stage 3c: computing sequenceFamily...", "compute_sequence_family")
    else:
        print("Stage 3c: computing sequenceFamily...")
    df_hardware_featured['sequenceFamily'] = df_hardware_featured['sequenceClass'].apply(
        lambda sc: _get_sequence_family(sc, cfg))
    df_hardware_featured['protocolReviewReason'] = df_hardware_featured.apply(
        lambda row: protocol_review_reason(row, cfg), axis=1)

    # Stage 4: dynamic contrast analysis
    df_dynamic = analyze_dynamic_series(df_hardware_featured, cfg, progress_callback=progress_callback)
    # Stage 5: propagate enhancement status
    df_final = propagate_enhancement_status(df_dynamic, cfg, progress_callback=progress_callback)

    df_final['mr_semantics_v2'] = df_final.apply(lambda r: json.dumps(v2_record(r, cfg), ensure_ascii=False, allow_nan=False), axis=1)

    if progress_callback:
        progress_callback("All processing steps completed. Saving results...", "process_complete")
    else:
        print("\n>>> All processing steps completed! Saving results... <<<")
    return df_final


def build_v2_dataframe(cleaned_df):
    """Parallel view with independently maskable attributes and compact JSON evidence."""
    identifiers = ['StudyInstanceUID', 'SeriesInstanceUID', 'SeriesFolder', 'SampleFileName',
                   'FileName', 'sequenceClass', 'sequenceFamily', 'protocolReviewReason', 'temporal_group',
                   'temporal_index', 'temporal_relation_status', 'temporal_evidence',
                   'dce_role', 'dce_phase_index', 'dce_order_status', 'dce_order_evidence', 'dce_source_evidence',
                   'mr_metadata_scope', 'mr_index_status', 'echo_times', 'b_values',
                   'mr_heterogeneous', 'mr_frame_index_file', 'mr_output_volume_mapping_status']
    out = cleaned_df[[c for c in identifiers if c in cleaned_df]].copy()
    rows = []
    for _, row in cleaned_df.iterrows():
        record = json.loads(row['mr_semantics_v2'])
        values = dict(mr_metadata_scope=record['metadata_scope'],
                      rule_version=record['schema_version'], config_digest=record['config_digest'])
        for name, attr in record['attributes'].items():
            val = attr['value']
            values[name] = json.dumps(val) if isinstance(val, (dict, list)) else val
            values[name + '_status'] = attr['status']
        values['attribute_evidence_json'] = json.dumps(record['attributes'], ensure_ascii=False)
        values['supervision_mask_json'] = json.dumps(record['supervision_mask'])
        rows.append(values)
    # Construct mixed semantic columns together. Pandas 3 otherwise infers a
    # string-only column from an initial UNKNOWN value and rejects later bools.
    semantic = pd.DataFrame(rows, index=out.index, dtype=object)
    return pd.concat([out.drop(columns=semantic.columns.intersection(out.columns)), semantic], axis=1)



def generate_standardized_name(row):
    """
    根据 MR_clean 输出的一行数据，生成标准化的序列名称。

    格式: {sequenceClass}_{standardOrientation}_{standardDimension}{suffixes}
    例如: T1_GRE_AX_3D_FS_C+

    Args:
        row (pd.Series): 包含 MR_clean 后字段的一行数据。

    Returns:
        str: 标准化序列名称。
    """
    parts = []

    # 1. 核心序列分类
    seq_class = str(row.get('sequenceClass', 'UNKNOWN')).strip()
    if seq_class and seq_class != 'UNKNOWN':
        parts.append(seq_class)
    else:
        parts.append('UNKNOWN')

    # 2. 方位
    orientation = str(row.get('standardOrientation', '')).strip().upper()
    if orientation and orientation != 'UNKNOWN':
        parts.append(orientation)

    # 3. 维度
    dimension = str(row.get('standardDimension', '')).strip().upper()
    if dimension and dimension != 'UNKNOWN':
        parts.append(dimension)

    # 4. 附加特征后缀
    suffixes = []
    if row.get('isFatSuppressed'):
        suffixes.append('FS')
    if row.get('isContrastEnhanced'):
        suffixes.append('C+')

    name = '_'.join(parts)
    if suffixes:
        name += '_' + '_'.join(suffixes)

    # 清理非法文件名字符
    name = "".join(c for c in name if c.isalnum() or c in "_-+.").strip()
    return name if name else 'UNKNOWN'


if __name__ == '__main__':
    # ================== 使用示例 ==================
    # 假设你有一个名为 'mri_data.csv' 的文件
    # df_raw = pd.read_csv('mri_data.csv')


    startTime = time()
    df_raw = pd.read_excel('combined_data.xlsx')
    # 执行完整的处理流程
    df_classified = process_mri_dataframe(df_raw)

    df_classified.to_excel('classified_data.xlsx', index=False)
    print("消耗时间%.1f秒" % (time()-startTime))

