python -m grpc_tools.protoc -I=protos \
-I=/Users/alireza/Desktop/PhD/Semester_2/DisrtibutedSystems/Projects/2pc-AlirezaAghaei-sbu/.venv/lib/python3.13/site-packages/ \
--python_out=generated \
--grpc_python_out=generated \
protos/common/v1/types.proto \
protos/server/v1/server_api.proto \
protos/runner/v1/runner_api.proto
