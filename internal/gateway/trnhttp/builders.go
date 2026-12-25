package trnhttp

import (
	"net/http"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"

	"google.golang.org/protobuf/proto"
)

type builderSpec struct {
	typ core.Transaction_Contract_ContractType
	new func() proto.Message
}

// builderEndpoints maps /wallet/<name> to its contract type and message.
// Names follow java-tron's CreateCommonTransactionServlet endpoint names.
var builderEndpoints = map[string]builderSpec{
	"createtransaction":       {core.Transaction_Contract_TransferContract, func() proto.Message { return &core.TransferContract{} }},
	"createaccount":           {core.Transaction_Contract_AccountCreateContract, func() proto.Message { return &core.AccountCreateContract{} }},
	"updateaccount":           {core.Transaction_Contract_AccountUpdateContract, func() proto.Message { return &core.AccountUpdateContract{} }},
	"accountpermissionupdate": {core.Transaction_Contract_AccountPermissionUpdateContract, func() proto.Message { return &core.AccountPermissionUpdateContract{} }},
	"transferasset":           {core.Transaction_Contract_TransferAssetContract, func() proto.Message { return &core.TransferAssetContract{} }},
	"createassetissue":        {core.Transaction_Contract_AssetIssueContract, func() proto.Message { return &core.AssetIssueContract{} }},
	"freezebalancev2":         {core.Transaction_Contract_FreezeBalanceV2Contract, func() proto.Message { return &core.FreezeBalanceV2Contract{} }},
	"unfreezebalancev2":       {core.Transaction_Contract_UnfreezeBalanceV2Contract, func() proto.Message { return &core.UnfreezeBalanceV2Contract{} }},
	"withdrawexpireunfreeze":  {core.Transaction_Contract_WithdrawExpireUnfreezeContract, func() proto.Message { return &core.WithdrawExpireUnfreezeContract{} }},
	"delegateresource":        {core.Transaction_Contract_DelegateResourceContract, func() proto.Message { return &core.DelegateResourceContract{} }},
	"undelegateresource":      {core.Transaction_Contract_UnDelegateResourceContract, func() proto.Message { return &core.UnDelegateResourceContract{} }},
	"cancelallunfreezev2":     {core.Transaction_Contract_CancelAllUnfreezeV2Contract, func() proto.Message { return &core.CancelAllUnfreezeV2Contract{} }},
	"unfreezebalance":         {core.Transaction_Contract_UnfreezeBalanceContract, func() proto.Message { return &core.UnfreezeBalanceContract{} }},
	"freezebalance":           {core.Transaction_Contract_FreezeBalanceContract, func() proto.Message { return &core.FreezeBalanceContract{} }},
	"votewitnessaccount":      {core.Transaction_Contract_VoteWitnessContract, func() proto.Message { return &core.VoteWitnessContract{} }},
	"withdrawbalance":         {core.Transaction_Contract_WithdrawBalanceContract, func() proto.Message { return &core.WithdrawBalanceContract{} }},
	"createwitness":           {core.Transaction_Contract_WitnessCreateContract, func() proto.Message { return &core.WitnessCreateContract{} }},
	"proposalcreate":          {core.Transaction_Contract_ProposalCreateContract, func() proto.Message { return &core.ProposalCreateContract{} }},
	"proposalapprove":         {core.Transaction_Contract_ProposalApproveContract, func() proto.Message { return &core.ProposalApproveContract{} }},
	"proposaldelete":          {core.Transaction_Contract_ProposalDeleteContract, func() proto.Message { return &core.ProposalDeleteContract{} }},
	"updatesetting":           {core.Transaction_Contract_UpdateSettingContract, func() proto.Message { return &core.UpdateSettingContract{} }},
	"updateenergylimit":       {core.Transaction_Contract_UpdateEnergyLimitContract, func() proto.Message { return &core.UpdateEnergyLimitContract{} }},
	"participateassetissue":   {core.Transaction_Contract_ParticipateAssetIssueContract, func() proto.Message { return &core.ParticipateAssetIssueContract{} }},
	"unfreezeasset":           {core.Transaction_Contract_UnfreezeAssetContract, func() proto.Message { return &core.UnfreezeAssetContract{} }},
	"updateasset":             {core.Transaction_Contract_UpdateAssetContract, func() proto.Message { return &core.UpdateAssetContract{} }},
	"setaccountid":            {core.Transaction_Contract_SetAccountIdContract, func() proto.Message { return &core.SetAccountIdContract{} }},
	"updatewitness":           {core.Transaction_Contract_WitnessUpdateContract, func() proto.Message { return &core.WitnessUpdateContract{} }},
	"clearabi":                {core.Transaction_Contract_ClearABIContract, func() proto.Message { return &core.ClearABIContract{} }},
}

// envelope holds the non-proto create-request options.
type envelope struct {
	feeLimit     int64
	permissionID int32
	extraData    string
	memo         []byte
}

// parseEnvelope reads Permission_id, fee_limit and extra_data from the raw
// JSON body (tronjson.UnmarshalMessage ignores these unknown fields). It is
// also tolerant of query parameters for the numeric/string fields.
func (c *req) parseEnvelope() (envelope, error) {
	var env envelope
	if n, ok, err := c.fieldInt64("fee_limit"); err != nil {
		return env, err
	} else if ok {
		env.feeLimit = n
	}
	if n, ok, err := c.fieldInt64("Permission_id", "permission_id"); err != nil {
		return env, err
	} else if ok {
		env.permissionID = int32(n)
	}
	if s, ok := c.fieldRaw("extra_data"); ok {
		env.extraData = s
	}
	if env.extraData != "" {
		if c.visible {
			env.memo = []byte(env.extraData)
		} else {
			b, err := decodeHexBytes(env.extraData)
			if err != nil {
				return env, invalidErr("invalid extra_data: %v", err)
			}
			env.memo = b
		}
	}
	return env, nil
}

func (c *req) serveBuilder(w http.ResponseWriter) bool {
	spec, ok := builderEndpoints[c.endpoint]
	if !ok {
		return false
	}
	env, err := c.parseEnvelope()
	if err != nil {
		c.writeErr(w, err)
		return true
	}
	msg := spec.new()
	if len(strings.TrimSpace(string(c.body))) > 0 {
		if err := tronjson.UnmarshalMessage(c.body, msg, c.uopts()); err != nil {
			c.writeErr(w, invalidErr("%v", err))
			return true
		}
	}
	c.finishCreate(w, spec.typ, msg, env, true)
	return true
}

// finishCreate calls CreateTransaction and prints it. When defensive is true
// Permission_id/extra_data are re-applied to the returned tx before printing
// (idempotent; protects against backends that ignore the opts).
func (c *req) finishCreate(w http.ResponseWriter, typ core.Transaction_Contract_ContractType, msg proto.Message, env envelope, defensive bool) {
	tx, _, err := c.h.b.CreateTransaction(c.r.Context(), typ, msg, backend.BuildTxOpts{
		FeeLimit:     env.feeLimit,
		PermissionID: env.permissionID,
		Memo:         env.memo,
	})
	if err != nil {
		c.writeErr(w, err)
		return
	}
	if defensive && tx != nil {
		tronjson.SetPermissionID(tx, env.permissionID)
		if err := tronjson.SetExtraData(tx, env.extraData, c.visible); err != nil {
			writePlain(w, http.StatusOK, tronjson.ErrorJSON(err.Error()))
			return
		}
	}
	out, err := tronjson.MarshalCreateTransaction(tx, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}
