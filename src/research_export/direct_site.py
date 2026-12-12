"""Fixed research routes and server-side source binding."""
import ssl

from .cohorts import CohortDenied, SOURCES


RELAY = 'https://192.0.0.193:8443'
DIRECT = {
    'dicom193': 'https://192.0.0.193:8444',
    'dicom136': 'https://172.17.250.136:8444',
    'dicoma800': 'https://172.21.0.27:8444',
}


def scope_source(scope):
    source = scope.get('source_id', 'dicom193')
    if type(source) is not str or source not in SOURCES:
        raise CohortDenied('SOURCE_SCOPE')
    return source


def site_source(config):
    source = config.get('site_source_id')
    if source is not None and (type(source) is not str or source not in SOURCES):
        raise CohortDenied('SITE_SOURCE_SCOPE')
    return source


def validate_site(config, scope):
    source = scope_source(scope)
    site = site_source(config)
    if site is not None and source != site:
        raise CohortDenied('SITE_SOURCE_SCOPE')
    return source


def cohort_endpoint(config, scope):
    if config.get('server') != RELAY:
        raise ValueError('unknown_grant')
    source = scope_source(scope)
    transport = scope.get('transport', 'relay')
    if transport == 'relay':
        return RELAY
    if transport == 'direct-v1':
        return DIRECT[source]
    raise CohortDenied('TRANSPORT_SCOPE')


def tls_context(config, endpoint):
    ca=config['ca']
    if endpoint != RELAY:
        site=next((source for source,url in DIRECT.items() if url==endpoint),None)
        if site is None or site not in config.get('direct_ca',{}):
            raise CohortDenied('DIRECT_CA_NOT_COMMISSIONED')
        ca=config['direct_ca'][site]
    context=ssl.create_default_context(cafile=ca)
    context.minimum_version=ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(config['certificate'],config['key'])
    return context
