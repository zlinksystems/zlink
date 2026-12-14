function(zlink_generate_test_certificate out_dir cert_var key_var)
  find_program(ZLINK_OPENSSL_EXECUTABLE openssl)
  if(NOT ZLINK_OPENSSL_EXECUTABLE)
    message(FATAL_ERROR
      "OpenSSL library was found (HTTPS client support is being built), but the 'openssl' "
      "command-line executable is not on PATH. It is required to generate the test TLS "
      "certificate. Install the OpenSSL CLI (it ships with most OpenSSL distributions, "
      "including vcpkg's openssl port) and make sure it is on PATH, then re-run configure.")
  endif()
  set(_test_cert "${out_dir}/server.crt")
  set(_test_key "${out_dir}/server.key")
  file(MAKE_DIRECTORY "${out_dir}")
  execute_process(
    COMMAND ${ZLINK_OPENSSL_EXECUTABLE}
      req -x509 -newkey rsa:2048 -nodes -days 7
      -subj /CN=localhost
      -addext subjectAltName=DNS:localhost
      -keyout "${_test_key}"
      -out "${_test_cert}"
    RESULT_VARIABLE _test_cert_result
    OUTPUT_VARIABLE _test_cert_output
    ERROR_VARIABLE _test_cert_error)
  if(NOT _test_cert_result EQUAL 0
      OR NOT EXISTS "${_test_cert}"
      OR NOT EXISTS "${_test_key}")
    message(FATAL_ERROR
      "Failed to generate the test TLS certificate with "
      "'${ZLINK_OPENSSL_EXECUTABLE}' (exit code ${_test_cert_result}). "
      "The test TLS certificate is required.\n"
      "openssl stdout:\n${_test_cert_output}\n"
      "openssl stderr:\n${_test_cert_error}")
  endif()
  set(${cert_var} "${_test_cert}" PARENT_SCOPE)
  set(${key_var} "${_test_key}" PARENT_SCOPE)
endfunction()
