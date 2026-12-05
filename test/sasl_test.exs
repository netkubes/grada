defmodule Grada.SaslTest do
  use ExUnit.Case, async: true

  # RFC 7677, section 3
  test "SCRAM-SHA-256 client messages and server signature" do
    {first, client} = Grada.Sasl.scram_first("user", "rOprNGfwEbeRWgbNEkqO")
    assert first == "n,,n=user,r=rOprNGfwEbeRWgbNEkqO"

    server_first =
      "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"

    assert {:ok, final, signature} = Grada.Sasl.scram_final(:sha256, "pencil", client, server_first)

    assert final ==
             "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0," <>
               "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="

    assert :ok = Grada.Sasl.scram_verify("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=", signature)
    assert {:error, _} = Grada.Sasl.scram_verify("v=AAAA", signature)
  end

  test "SCRAM rejects a server nonce that does not extend the client's" do
    {_first, client} = Grada.Sasl.scram_first("user", "abc")
    assert {:error, :sasl_scram_nonce} = Grada.Sasl.scram_final(:sha256, "p", client, "r=xyz,s=c2FsdA==,i=4096")
  end

  test "SCRAM server errors" do
    assert {:error, {:sasl_authentication_failed, "invalid-proof"}} =
             Grada.Sasl.scram_verify("e=invalid-proof", <<>>)
  end

  test "user names escape = and ," do
    {first, _} = Grada.Sasl.scram_first("a=b,c", "n")
    assert first == "n,,n=a=3Db=2Cc,r=n"
  end
end
