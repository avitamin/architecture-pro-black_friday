FROM kazhem/pymongo_api:1.0.0
WORKDIR /gateway
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY . ./
CMD ["app:app", "--host", "0.0.0.0", "--port", "8080"]
