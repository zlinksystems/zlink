#include <clang/AST/DeclCXX.h>
#include <clang/AST/DeclFriend.h>
#include <clang/AST/DeclTemplate.h>
#include <clang/AST/ExprConcepts.h>
#include <clang/AST/Stmt.h>
#include <clang/Frontend/CompilerInstance.h>
#include <clang/Sema/Lookup.h>
#include <clang/Tooling/Tooling.h>
#include <llvm/ADT/STLExtras.h>
#include <llvm/Support/JSON.h>
#include <llvm/Support/raw_ostream.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace
{
using namespace clang;
namespace fs = std::filesystem;
namespace json = llvm::json;

constexpr std::array checked_names = {"async", "submit", "yield", "defer"};

const NamedDecl *unwrap (const NamedDecl *decl)
{
    if (const auto *shadow = dyn_cast<UsingShadowDecl> (decl))
        return unwrap (shadow->getTargetDecl ());
    if (const auto *templ = dyn_cast<TemplateDecl> (decl))
        if (const auto *target = templ->getTemplatedDecl ())
            return target;
    return decl;
}

class surface_t final : public ASTConsumer
{
  public:
    surface_t (CompilerInstance &compiler,
               const std::vector<fs::path> &include_roots,
               json::Object &surface,
               json::Array &unresolved,
               bool &failed) :
        compiler_ (compiler),
        include_roots_ (include_roots),
        surface_ (surface),
        unresolved_ (unresolved),
        failed_ (failed)
    {
    }

    void HandleTranslationUnit (ASTContext &context) override
    {
        if (compiler_.getDiagnostics ().hasErrorOccurred ())
            return;
        scan_scope (context.getTranslationUnitDecl (), "", false);
        for (std::size_t index = 0; index < returns_.size (); ++index) {
            const auto [type, from] = returns_[index];
            scan_return (type, from);
        }
    }

  private:
    Sema &sema () const { return compiler_.getSema (); }

    void fail (llvm::StringRef name, llvm::StringRef reason)
    {
        llvm::errs () << "FAIL " << name << ": " << reason << '\n';
        failed_ = true;
    }

    fs::path source_path (const Decl *decl) const
    {
        const auto &sources = sema ().getSourceManager ();
        return sources.getFilename (sources.getExpansionLoc (decl->getLocation ())).str ();
    }

    bool installed (const Decl *decl) const
    {
        const auto path = source_path (decl);
        return llvm::any_of (include_roots_, [&] (const fs::path &root) {
            const auto relative = path.lexically_relative (root);
            return !relative.empty () && *relative.begin () != "..";
        });
    }

    std::string source (const Decl *decl) const
    {
        const auto &sources = sema ().getSourceManager ();
        return source_path (decl).string () + ":"
               + std::to_string (sources.getExpansionLineNumber (decl->getLocation ()));
    }

    void
    scan_namespace (const NamespaceDecl *scope, const std::string &prefix, bool reexported = false)
    {
        scope = scope->getCanonicalDecl ();
        if (namespace_stack_.contains (scope)
            || !namespaces_.emplace (scope, prefix, reexported).second)
            return;
        namespace_stack_.insert (scope);
        for (const auto *part : scope->redecls ())
            scan_scope (part, prefix, reexported);
        namespace_stack_.erase (scope);
    }

    static std::string qualify (const std::string &prefix, const std::string &name)
    {
        return prefix.empty () ? name : prefix + "::" + name;
    }

    void scan_scope (const DeclContext *scope, const std::string &prefix, bool reexported)
    {
        for (const auto *decl : scope->decls ()) {
            if (const auto *directive = dyn_cast<UsingDirectiveDecl> (decl)) {
                if (reexported || installed (directive))
                    scan_namespace (directive->getNominatedNamespace (), prefix, true);
                continue;
            }
            const auto *named = dyn_cast<NamedDecl> (decl);
            if (!named)
                continue;
            const auto *target = unwrap (named);
            if (const auto *child = dyn_cast<NamespaceDecl> (target)) {
                if (!child->isAnonymousNamespace () && child->getName () != "detail"
                    && (!prefix.empty () || reexported
                        || llvm::any_of (child->redecls (), [&] (const NamespaceDecl *part) {
                               return installed (part);
                           })))
                    scan_namespace (child, qualify (prefix, child->getNameAsString ()), reexported);
                continue;
            }
            if (!reexported && !installed (named))
                continue;
            const auto name = named->getNameAsString ();
            const auto visible = qualify (prefix, name);
            if (name != "defer" && llvm::is_contained (checked_names, name)
                && isa<ValueDecl> (target)) {
                const std::string kind = isa<FunctionDecl> (target) ? "function" : "value";
                fail (visible,
                      "public namespace " + kind + " exposes a terminator at " + source (named));
            }
            if (const auto *alias = dyn_cast<NamespaceAliasDecl> (target)) {
                if (name != "detail")
                    scan_namespace (alias->getNamespace (), visible, true);
            } else if (const auto *function = dyn_cast<FunctionDecl> (target)) {
                if (function->getType ()->isFunctionType ())
                    collect_return (function, visible);
            } else if (const auto *specialization =
                         dyn_cast<ClassTemplateSpecializationDecl> (target)) {
                if (specialization->getSpecializationKind () == TSK_ExplicitSpecialization
                    || isa<ClassTemplatePartialSpecializationDecl> (specialization))
                    if (const auto *definition = specialization->getDefinition ())
                        scan_record (
                          definition,
                          visible + " ["
                            + sema ().getASTContext ().getRecordType (specialization).getAsString ()
                            + "]",
                          definition, true, visible);
            } else if (named->getIdentifier ()) {
                scan_named_type (named, target, visible);
            }
        }
    }

    void scan_named_type (const NamedDecl *named,
                          const NamedDecl *target,
                          const std::string &visible,
                          bool exposed_by_name = true)
    {
        if (const auto *record = dyn_cast<CXXRecordDecl> (target)) {
            if (const auto *definition = record->getDefinition ())
                scan_record (definition, visible, named == target ? definition : named,
                             exposed_by_name);
            else if (llvm::StringRef (visible).ends_with ("_call_t"))
                fail (visible, "incomplete public call type at " + source (named));
        } else if (const auto *alias = dyn_cast<TypedefNameDecl> (target)) {
            const auto type = resolve_alias_type (alias->getUnderlyingType (), named);
            const auto *record = resolve_record (type, named);
            if (record)
                scan_record (record, visible, named, exposed_by_name);
            else if (llvm::StringRef (visible).ends_with ("_call_t")
                     || (type->isDependentType () && !type->isTemplateTypeParmType ()
                         && !is_external_template (type))
                     || type->getAsCXXRecordDecl ())
                fail (visible, "cannot resolve public alias at " + source (named));
        }
    }

    bool is_external_template (QualType type) const
    {
        const auto *specialization = type->getAs<TemplateSpecializationType> ();
        const auto *templ =
          specialization ? specialization->getTemplateName ().getAsTemplateDecl () : nullptr;
        return templ && !installed (templ);
    }

    const NamedDecl *dependent_member (const DependentNameType *type, const Decl *from)
    {
        const auto *qualifier = type->getQualifier ()->getAsType ();
        const auto *parent = qualifier ? resolve_record (QualType (qualifier, 0), from) : nullptr;
        if (!parent)
            return nullptr;
        LookupResult lookup (sema (), type->getIdentifier (), from->getLocation (),
                             Sema::LookupOrdinaryName);
        lookup.suppressDiagnostics ();
        sema ().LookupQualifiedName (lookup, const_cast<CXXRecordDecl *> (parent));
        return lookup.isSingleResult () ? unwrap (lookup.getFoundDecl ()) : nullptr;
    }

    QualType resolve_alias_type (QualType type, const Decl *from)
    {
        std::set<const TypedefNameDecl *> visited;
        while (const auto *dependent = type->getAs<DependentNameType> ()) {
            const auto *alias =
              dyn_cast_or_null<TypedefNameDecl> (dependent_member (dependent, from));
            if (!alias || !visited.insert (alias).second)
                break;
            type = alias->getUnderlyingType ();
        }
        return type;
    }

    const CXXRecordDecl *resolve_record (QualType type, const Decl *from)
    {
        if (const auto *record = type->getAsCXXRecordDecl ()) {
            if (!record->hasDefinition () && !type->isDependentType ())
                sema ().isCompleteType (from->getLocation (), type);
            return record->getDefinition ();
        }
        if (const auto *dependent = type->getAs<DependentNameType> ()) {
            if (const auto *nested =
                  dyn_cast_or_null<CXXRecordDecl> (dependent_member (dependent, from)))
                return nested->getDefinition ();
        }
        if (const auto *specialization = type->getAs<TemplateSpecializationType> ()) {
            if (const auto *templ = dyn_cast_or_null<ClassTemplateDecl> (
                  specialization->getTemplateName ().getAsTemplateDecl ())) {
                // A dependent specialization with partial specializations has no
                // single surface until its arguments are known.
                llvm::SmallVector<ClassTemplatePartialSpecializationDecl *, 4> partials;
                templ->getPartialSpecializations (partials);
                if (partials.empty ())
                    return templ->getTemplatedDecl ()->getDefinition ();
            }
        }
        return nullptr;
    }

    void member_names (const CXXRecordDecl *record,
                       std::set<DeclarationName> &names,
                       std::set<const CXXRecordDecl *> &visited,
                       const std::string &visible)
    {
        if (!visited.insert (record).second)
            return;
        for (const auto *decl : record->decls ()) {
            if (const auto *named = dyn_cast<NamedDecl> (decl))
                if (named->getDeclName () && !named->isImplicit ()
                    && !isa<CXXConstructorDecl, CXXDestructorDecl> (unwrap (named)))
                    names.insert (named->getDeclName ());
        }
        for (const auto &base : record->bases ()) {
            if (const auto *definition = resolve_record (base.getType (), record))
                member_names (definition, names, visited, visible);
            else
                fail (visible, "cannot resolve base " + base.getType ().getAsString () + " at "
                                 + source (record));
        }
    }

    template <typename Inspect>
    void lookup_public_members (const CXXRecordDecl *record,
                                DeclarationName name,
                                const Decl *at,
                                const std::string &visible,
                                bool checked,
                                const Inspect &inspect,
                                bool dependent = false)
    {
        LookupResult lookup (sema (), name, at->getLocation (), Sema::LookupOrdinaryName);
        lookup.suppressDiagnostics ();
        sema ().LookupQualifiedName (lookup, const_cast<CXXRecordDecl *> (record));
        if (lookup.isAmbiguous ()) {
            if (checked)
                fail (visible,
                      "ambiguous lookup for " + name.getAsString () + " at " + source (at));
            return;
        }
        if (lookup.empty ()) {
            // Clang omits dependent bases from pattern lookup. Follow resolved
            // patterns to discover exposed types, and diagnose terminators
            // whose final lookup needs substitution.
            for (const auto &base : record->bases ())
                if (base.getType ()->isDependentType () && base.getAccessSpecifier () == AS_public)
                    if (const auto *definition = resolve_record (base.getType (), record))
                        lookup_public_members (definition, name, at, visible, checked, inspect,
                                               true);
            return;
        }
        for (auto it = lookup.begin (); it != lookup.end (); ++it)
            if (it.getAccess () == AS_public
                && (!(*it)->isImplicit () || isa<UsingShadowDecl, IndirectFieldDecl> (*it)))
                inspect (*it, dependent);
    }

    bool invocable_constraint (const Expr *expr, QualType parameter)
    {
        if (const auto *concept_use =
              dyn_cast<ConceptSpecializationExpr> (expr->IgnoreParenImpCasts ())) {
            const auto name = concept_use->getNamedConcept ()->getQualifiedNameAsString ();
            const auto arguments = concept_use->getTemplateArguments ();
            return (name == "std::invocable" || name == "std::regular_invocable")
                   && !arguments.empty () && arguments.front ().getKind () == TemplateArgument::Type
                   && sema ().getASTContext ().hasSameType (
                     arguments.front ().getAsType ().getNonReferenceType ().getUnqualifiedType (),
                     parameter);
        }
        if (const auto *binary = dyn_cast<BinaryOperator> (expr->IgnoreParenImpCasts ()))
            return binary->getOpcode () == BO_LAnd
                   && (invocable_constraint (binary->getLHS (), parameter)
                       || invocable_constraint (binary->getRHS (), parameter));
        return false;
    }

    bool callable_parameter (const ParmVarDecl *parameter, const CXXMethodDecl *method)
    {
        const auto type = parameter->getType ().getNonReferenceType ().getUnqualifiedType ();
        if (type->isFunctionPointerType () || type->isFunctionType ())
            return true;
        if (const auto *specialization = type->getAs<TemplateSpecializationType> ()) {
            if (const auto *decl = specialization->getTemplateName ().getAsTemplateDecl ()) {
                if (decl->getQualifiedNameAsString () == "std::function")
                    return true;
            }
        }
        if (const auto *record = type->getAsCXXRecordDecl ()) {
            const auto *definition = record->getDefinition ();
            if (!definition)
                return false;
            const auto name =
              sema ().getASTContext ().DeclarationNames.getCXXOperatorName (OO_Call);
            LookupResult lookup (sema (), name, parameter->getLocation (),
                                 Sema::LookupOrdinaryName);
            lookup.suppressDiagnostics ();
            sema ().LookupQualifiedName (lookup, const_cast<CXXRecordDecl *> (definition));
            return !lookup.isAmbiguous ()
                   && std::any_of (lookup.begin (), lookup.end (), [] (auto it) {
                          const auto *call = dyn_cast<CXXMethodDecl> (unwrap (it));
                          return call && call->getAccess () == AS_public && !call->isDeleted ();
                      });
        }
        const auto *templ = method->getDescribedFunctionTemplate ();
        if (!templ)
            return false;
        // The two HTTP builders accept an unconstrained forwarding callback in their published API.
        const auto owner = method->getParent ()->getQualifiedNameAsString ();
        if ((owner == "zlink::http_client::request_builder_t"
             || owner == "zlink::http_client::server_request_builder_t")
            && method->getName () == "async" && method->getNumParams () == 1
            && templ->getTemplateParameters ()->size () == 2
            && parameter->getType ()->isRValueReferenceType ()) {
            const auto *callback =
              dyn_cast<TemplateTypeParmDecl> (templ->getTemplateParameters ()->getParam (1));
            if (callback && callback->getName () == "TCallback"
                && sema ().getASTContext ().hasSameType (type,
                                                         QualType (callback->getTypeForDecl (), 0)))
                return true;
        }
        llvm::SmallVector<const Expr *, 4> constraints;
        templ->getAssociatedConstraints (constraints);
        return llvm::any_of (constraints, [&] (const Expr *constraint) {
            return invocable_constraint (constraint, type);
        });
    }

    void scan_record (const CXXRecordDecl *record,
                      const std::string &visible,
                      const Decl *declaration,
                      bool named,
                      std::string filter_name = {})
    {
        if (named)
            named_records_.insert (record->getCanonicalDecl ());
        if (auto [it, inserted] = records_.emplace (visible, record); !inserted) {
            if (it->second != record)
                fail (visible, "ambiguous public type at " + source (declaration));
            return;
        }
        const bool expand_nested = record_stack_.insert (record).second;
        json::Array methods;
        json::Array completion;
        json::Array callbacks;
        std::set<DeclarationName> names;
        std::set<const CXXRecordDecl *> bases;
        member_names (record, names, bases, visible);
        for (const auto *decl : record->decls ()) {
            if (const auto *friend_decl = dyn_cast<FriendDecl> (decl)) {
                const auto *friend_name = friend_decl->getFriendDecl ();
                if (friend_name && friend_name->getIdentifier ()
                    && friend_name->getName () != "defer"
                    && llvm::is_contained (checked_names, friend_name->getName ()))
                    fail (visible, "ADL friend exposes " + friend_name->getNameAsString () + " at "
                                     + source (friend_name));
            }
        }
        for (const char *name : checked_names)
            names.insert (&sema ().getASTContext ().Idents.get (name));

        // LookupQualifiedName resolves hiding and merges access across bases.
        // The lookup result keeps the access of a public using-declaration.
        for (const auto name : names) {
            const bool checked =
              name.isIdentifier ()
              && llvm::is_contained (checked_names, name.getAsIdentifierInfo ()->getName ());
            bool exposed = false;
            unsigned completes = 0;
            unsigned callbacks_count = 0;
            lookup_public_members (
              record, name, declaration, visible, checked,
              [&] (const NamedDecl *member, bool dependent) {
                  const auto *target = unwrap (member);
                  const auto *function = dyn_cast<CXXMethodDecl> (target);
                  if (function && function->isDeleted ())
                      return;
                  if (function
                      || (checked && name.getAsIdentifierInfo ()->getName () != "defer"
                          && isa<FieldDecl, IndirectFieldDecl, VarDecl> (target))) {
                      if (checked && dependent)
                          fail (visible, "dependent base needs substitution for "
                                           + name.getAsString () + " at " + source (member));
                      exposed = true;
                      if (function) {
                          collect_return (function, visible + "::" + name.getAsString ());
                          if (!name.isIdentifier ())
                              return;
                          const auto return_type = function->getReturnType ();
                          const auto *returned =
                            return_type.getNonReferenceType ()->getAsCXXRecordDecl ();
                          const bool fluent =
                            returned
                            && (returned->getCanonicalDecl () == record->getCanonicalDecl ()
                                || returned->getCanonicalDecl ()
                                     == function->getParent ()->getCanonicalDecl ());
                          if (checked && (fluent || function->isStatic ())
                              && name.getAsString () != "defer")
                              fail (visible, "static or fluent terminator " + name.getAsString ()
                                               + " at " + source (member));
                          if (!fluent && !function->isStatic ()) {
                              if (checked && name.getAsString () != "defer"
                                  && llvm::any_of (
                                    function->parameters (), [&] (const auto *parameter) {
                                        return callable_parameter (parameter, function);
                                    }))
                                  ++callbacks_count;
                              else
                                  ++completes;
                          }
                      } else {
                          ++completes;
                      }
                  } else if ((checked && isa<UnresolvedUsingValueDecl> (target))
                             || isa<UnresolvedUsingTypenameDecl> (target)) {
                      fail (visible, "cannot resolve public using " + name.getAsString () + " at "
                                       + source (member));
                  } else if (expand_nested && name.isIdentifier ()) {
                      scan_named_type (member, target, visible + "::" + name.getAsString (), named);
                  }
              });
            if (exposed && checked)
                methods.emplace_back (name.getAsString ());
            for (unsigned index = 0; index < completes; ++index)
                completion.emplace_back (name.getAsString ());
            for (unsigned index = 0; index < callbacks_count; ++index)
                callbacks.emplace_back (name.getAsString ());
        }
        if (expand_nested)
            record_stack_.erase (record);
        surface_[visible] =
          json::Object{{"named", named},
                       {"name", filter_name.empty () ? visible : std::move (filter_name)},
                       {"source", source (declaration)},
                       {"methods", std::move (methods)},
                       {"completion", std::move (completion)},
                       {"callbacks", std::move (callbacks)}};
    }

    void collect_return (const FunctionDecl *function, const std::string &visible)
    {
        const auto type = function->getReturnType ();
        const auto *placeholder = type->getContainedAutoType ();
        if (placeholder && placeholder->getDeducedType ().isNull ()) {
            if (!undeduced_returns_.insert (function->getCanonicalDecl ()).second)
                return;
            // Clang does not deduce template placeholders in the primary pattern.
            // A single return expression with a known record pattern still exposes that record.
            if (const auto *body = dyn_cast_or_null<CompoundStmt> (function->getBody ())) {
                if (body->size () == 1) {
                    if (const auto *statement = dyn_cast<ReturnStmt> (body->body_front ())) {
                        if (const auto *value = statement->getRetValue ()) {
                            if (resolve_record (value->getType (), function)) {
                                returns_.emplace_back (value->getType (), visible);
                                return;
                            }
                        }
                    }
                }
            }
            unresolved_.emplace_back (
              json::Object{{"name", function->getQualifiedNameAsString ()},
                           {"signature", function->getType ().getAsString ()},
                           {"source", source (function)}});
            return;
        }
        returns_.emplace_back (type, visible);
    }

    void scan_return (QualType type, const std::string &from)
    {
        type = type.getCanonicalType ().getUnqualifiedType ();
        if (!returned_types_.insert (type.getTypePtr ()).second)
            return;
        if (type->isPointerType () || type->isReferenceType ()) {
            scan_return (type->getPointeeType (), from);
            return;
        }
        if (const auto *array = sema ().getASTContext ().getAsArrayType (type)) {
            scan_return (array->getElementType (), from);
            return;
        }
        if (const auto *function = type->getAs<FunctionType> ()) {
            scan_return (function->getReturnType (), from);
            return;
        }

        const auto scan_arguments = [&] (llvm::ArrayRef<TemplateArgument> arguments) {
            for (const auto &arg : arguments)
                if (arg.getKind () == TemplateArgument::Type)
                    scan_return (arg.getAsType (), from);
        };
        const auto *specialization = type->getAs<TemplateSpecializationType> ();
        const auto *record = type->getAsCXXRecordDecl ();
        if (specialization)
            scan_arguments (specialization->template_arguments ());
        if (const auto *concrete = dyn_cast_or_null<ClassTemplateSpecializationDecl> (record))
            scan_arguments (concrete->getTemplateArgs ().asArray ());

        const Decl *origin = record;
        if (!origin && specialization)
            origin = specialization->getTemplateName ().getAsTemplateDecl ();
        if (!origin || !installed (origin))
            return;
        record = resolve_record (type, origin);
        if (!record) {
            if (type->isDependentType ())
                fail (from, "cannot resolve returned type " + type.getAsString () + " at "
                              + source (origin));
            return;
        }
        if (named_records_.contains (record->getCanonicalDecl ()))
            return;
        if (const auto *pattern = record->getTemplateInstantiationPattern ())
            if (named_records_.contains (pattern->getCanonicalDecl ()))
                return;
        scan_record (record, from + " returns " + type.getAsString (), record, false);
    }

    CompilerInstance &compiler_;
    const std::vector<fs::path> &include_roots_;
    json::Object &surface_;
    json::Array &unresolved_;
    bool &failed_;
    std::set<const NamespaceDecl *> namespace_stack_;
    std::set<std::tuple<const NamespaceDecl *, std::string, bool>> namespaces_;
    std::map<std::string, const CXXRecordDecl *> records_;
    std::set<const CXXRecordDecl *> named_records_;
    std::set<const CXXRecordDecl *> record_stack_;
    std::set<const FunctionDecl *> undeduced_returns_;
    std::set<const Type *> returned_types_;
    std::vector<std::pair<QualType, std::string>> returns_;
};

class surface_action_t final : public ASTFrontendAction
{
  public:
    surface_action_t (const std::vector<fs::path> &include_roots,
                      json::Object &surface,
                      json::Array &unresolved,
                      bool &failed) :
        include_roots_ (include_roots),
        surface_ (surface),
        unresolved_ (unresolved),
        failed_ (failed)
    {
    }

    std::unique_ptr<ASTConsumer> CreateASTConsumer (CompilerInstance &compiler,
                                                    llvm::StringRef) override
    {
        return std::make_unique<surface_t> (compiler, include_roots_, surface_, unresolved_,
                                            failed_);
    }

  private:
    const std::vector<fs::path> &include_roots_;
    json::Object &surface_;
    json::Array &unresolved_;
    bool &failed_;
};
} // namespace

int main (int argc, char **argv)
{
    if (argc < 4)
        return 1;
    std::vector<fs::path> include_roots;
    std::vector<std::string> args = {"-std=c++20"};
    std::set<fs::path> headers;
    int i = 2;
    for (; i < argc && std::string_view (argv[i]) != "--"; ++i) {
        const auto root = fs::absolute (argv[i]).lexically_normal ();
        include_roots.push_back (root);
        args.emplace_back ("-I" + root.string ());
        std::size_t count = 0;
        for (const auto &entry : fs::recursive_directory_iterator (root)) {
            if (entry.is_regular_file () && entry.path ().extension () == ".hpp") {
                const auto header = entry.path ().lexically_relative (root);
                if (!headers.insert (header).second) {
                    llvm::errs () << "FAIL duplicate installed header " << header.string () << '\n';
                    return 1;
                }
                ++count;
            }
        }
        if (!count) {
            llvm::errs () << "FAIL no installed headers in " << root.string () << '\n';
            return 1;
        }
    }
    for (++i; i < argc; ++i)
        args.emplace_back ("-I" + std::string (argv[i]));

    std::string tu;
    for (const auto &header : headers)
        tu += "#include <" + header.generic_string () + ">\n";
    json::Object surface;
    json::Array unresolved;
    bool failed = false;
    const auto parsed = tooling::runToolOnCodeWithArgs (
      std::make_unique<surface_action_t> (include_roots, surface, unresolved, failed), tu, args,
      "terminator_inventory.cpp", argv[1]);
    if (!parsed || failed)
        return 1;
    llvm::outs () << json::Value (json::Object{{"headers", static_cast<int64_t> (headers.size ())},
                                               {"surface", std::move (surface)},
                                               {"unresolvedReturns", std::move (unresolved)}})
                  << '\n';
}
