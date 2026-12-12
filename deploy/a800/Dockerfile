FROM xray_train:v2
COPY wheels /tmp/dicom-wheels
RUN python -m venv /opt/dicom-venv && /opt/dicom-venv/bin/python -m pip install --no-index --find-links=/tmp/dicom-wheels /tmp/dicom-wheels/*.whl
ENV PATH="/opt/dicom-venv/bin:$PATH" EVENTLET_NO_GREENDNS=yes PYTHONUNBUFFERED=1
WORKDIR /app
ENTRYPOINT ["/opt/dicom-venv/bin/python"]
CMD ["-m", "src.web.app"]
